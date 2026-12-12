package com.bitsofbigdata.sparky.testkit

import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf

/**
 * Optional clean-up for tests that share one SparkSession. Every piece works on any session (your
 * own or [[SparkyTestSession]]'s) and in any test framework; use only the ones you need.
 *
 * {{{
 *   // around one test body
 *   Isolation.isolated(spark) { ... }
 *
 *   // or with your framework's hooks (ScalaTest BeforeAndAfterEach, JUnit @BeforeEach/@AfterEach)
 *   private var snapshot: Isolation.Snapshot = _
 *   override def beforeEach(): Unit = snapshot = Isolation.snapshot(spark)
 *   override def afterEach(): Unit = snapshot.restore()
 *
 *   // single pieces
 *   Isolation.withConf(spark, "spark.sql.ansi.enabled" -> "true") { ... }
 *   Isolation.stopStreams(spark)
 *   Isolation.clearCaches(spark)
 * }}}
 */
object Isolation {

  /** What [[Snapshot.restore]] does; each step can be switched off. */
  final case class Options(
      restoreConf: Boolean = true,
      dropCatalogObjects: Boolean = true,
      stopStreams: Boolean = true,
      clearCaches: Boolean = true)

  object Options {
    /** Default full cleanup for sequential tests sharing one session. */
    val Default: Options = Options()

    /**
     * Safe for parallel tests sharing one SparkContext (each on its own `newSession()`):
     * restores runtime conf and stops this session's streams, leaving shared caches and catalog alone.
     */
    val Parallel: Options = Options(clearCaches = false, dropCatalogObjects = false)
  }

  /** Default full cleanup for sequential tests sharing one session (Java-friendly static). */
  def defaultOptions: Options = Options.Default

  /** Safe cleanup for parallel tests sharing one SparkContext (Java-friendly static). */
  def parallelOptions: Options = Options.Parallel

  /**
   * The session's settings and catalog at one moment. `restore()` stops streaming queries started
   * since, drops temporary views, tables and databases created since, puts runtime settings back
   * (static and SparkContext settings cannot change) and clears Spark's and Delta's caches. Every
   * step runs; the first failure is rethrown at the end.
   */
  final class Snapshot private[Isolation] (spark: SparkSession, options: Options) {
    private val conf = spark.conf.getAll
    private val catalog = if (options.dropCatalogObjects) CatalogState.of(spark) else CatalogState.empty

    def restore(): Unit = {
      val steps = Seq[(Boolean, () => Unit)](
        options.stopStreams        -> (() => Isolation.stopStreams(spark)),
        options.dropCatalogObjects -> (() => CatalogState.of(spark).dropAddedSince(spark, catalog)),
        options.restoreConf        -> (() => restoreConfTo(spark, conf)),
        options.clearCaches        -> (() => Isolation.clearCaches(spark)))
      val errors = steps.collect { case (true, step) => step }
        .flatMap(step => try { step(); None } catch { case NonFatal(e) => Some(e) })
      errors.headOption.foreach { first =>
        errors.tail.foreach(first.addSuppressed)
        throw first
      }
    }
  }

  def snapshot(spark: SparkSession): Snapshot = new Snapshot(spark, Options())

  def snapshot(spark: SparkSession, options: Options): Snapshot = new Snapshot(spark, options)

  /** Runs `body`, then undoes what it did to the session (see [[Snapshot]]). */
  def isolated[T](spark: SparkSession, options: Options = Options())(body: => T): T = {
    val s = snapshot(spark, options)
    try body
    finally s.restore()
  }

  /** Runs `body` with these runtime settings, then puts the previous values back. */
  def withConf[T](spark: SparkSession, settings: (String, String)*)(body: => T): T = {
    val before = settings.map { case (k, _) => k -> spark.conf.getOption(k) }
    settings.foreach { case (k, v) => spark.conf.set(k, v) }
    try body
    finally before.foreach {
      case (k, Some(v)) => spark.conf.set(k, v)
      case (k, None)    => spark.conf.unset(k)
    }
  }

  /** Stops every streaming query still running on the session. */
  def stopStreams(spark: SparkSession): Unit = spark.streams.active.foreach(_.stop())

  /** Clears cached data (`spark.catalog.clearCache`) and, with delta-spark on the classpath, Delta's table cache. */
  def clearCaches(spark: SparkSession): Unit = {
    spark.catalog.clearCache()
    if (SparkyTestSession.deltaAvailable) DeltaHooks.clearCache()
  }

  private def restoreConfTo(spark: SparkSession, before: Map[String, String]): Unit = {
    val now = spark.conf.getAll
    def static(k: String) = SQLConf.isStaticConfigKey(k)
    (now.keySet -- before.keySet).filterNot(static).foreach(k => spark.conf.unset(k))
    before.foreach { case (k, v) => if (!now.get(k).contains(v) && !static(k)) spark.conf.set(k, v) }
  }
}

/** Temp views, global temp views, temp functions, tables, databases and current DB of a session. */
private[testkit] final case class CatalogState(
    databases: Set[String],
    tables: Set[(String, String)],
    views: Set[String],
    globalViews: Set[String],
    tempFunctions: Set[String],
    currentDatabase: String) {

  def dropAddedSince(spark: SparkSession, before: CatalogState): Unit = {
    (views -- before.views).foreach(v => spark.catalog.dropTempView(v))
    (globalViews -- before.globalViews).foreach(v => spark.catalog.dropGlobalTempView(v))
    val classicOpt = spark match {
      case c: org.apache.spark.sql.classic.SparkSession => Some(c)
      case _ => None
    }
    classicOpt.foreach { classic =>
      (tempFunctions -- before.tempFunctions).foreach(fn => classic.sessionState.catalog.dropTempFunction(fn, ignoreIfNotExists = true))
    }
    (tables -- before.tables).filter { case (db, _) => before.databases.contains(db) }.foreach { case (db, t) =>
      spark.sql(s"DROP TABLE IF EXISTS `$db`.`$t`")
    }
    (databases -- before.databases).foreach(db => spark.sql(s"DROP DATABASE IF EXISTS `$db` CASCADE"))
    val targetDb = if (before.currentDatabase.nonEmpty && before.databases.contains(before.currentDatabase)) before.currentDatabase else "default"
    if (spark.catalog.currentDatabase != targetDb) spark.sql(s"USE `$targetDb`")
  }
}

private[testkit] object CatalogState {
  val empty: CatalogState = CatalogState(Set.empty, Set.empty, Set.empty, Set.empty, Set.empty, "")

  /** From the session catalog directly (no query: the Dataset-returning catalog API plans and decodes rows). */
  def of(spark: SparkSession): CatalogState = spark match {
    case classic: org.apache.spark.sql.classic.SparkSession =>
      val catalog = classic.sessionState.catalog
      val dbs = catalog.listDatabases().toSet
      val tables = dbs.toSeq.flatMap(db => catalog.listTables(db, "*", includeLocalTempViews = false))
        .flatMap(t => t.database.map(_ -> t.table)).toSet
      val views = catalog.listLocalTempViews("*").map(_.table).toSet
      val globalViews = classic.sharedState.globalTempViewManager.listViewNames("*").toSet
      val tempFunctions = catalog.listFunctions(catalog.getCurrentDatabase, "*").collect {
        case (id, "USER") if id.database.isEmpty => id.funcName
      }.toSet
      CatalogState(dbs, tables, views, globalViews, tempFunctions, catalog.getCurrentDatabase)
    case other =>
      throw new UnsupportedOperationException(
        s"sparky-testkit: catalog isolation requires a classic SparkSession, got ${other.getClass.getName}")
  }
}

/** Delta calls, in their own object so the testkit loads without delta-spark on the classpath. */
private[testkit] object DeltaHooks {
  def clearCache(): Unit = org.apache.spark.sql.delta.DeltaLog.clearCache()
}
