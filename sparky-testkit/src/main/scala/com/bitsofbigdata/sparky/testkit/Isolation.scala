package com.bitsofbigdata.sparky.testkit

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, Identifier, SupportsNamespaces, TableCatalog}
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
@com.bitsofbigdata.sparky.Experimental
object Isolation {

  /** What [[Snapshot.restore]] does; each step can be switched off. */
  @com.bitsofbigdata.sparky.Experimental
  final case class Options(
      restoreConf: Boolean = true,
      dropCatalogObjects: Boolean = true,
      stopStreams: Boolean = true,
      clearCaches: Boolean = true)

  @com.bitsofbigdata.sparky.Experimental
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
  @com.bitsofbigdata.sparky.Experimental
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

/** Temp views, global temp views, temp functions, tables, databases, v2 catalogs and current DB of a session. */
private[testkit] final case class CatalogState(
    databases: Set[String],
    tables: Set[(String, String)],
    views: Set[String],
    globalViews: Set[String],
    tempFunctions: Set[String],
    currentDatabase: String,
    v2Catalogs: Map[String, V2CatalogState] = Map.empty) {

  def dropAddedSince(spark: SparkSession, before: CatalogState): Unit = {
    (views -- before.views).foreach(v => spark.catalog.dropTempView(v))
    (globalViews -- before.globalViews).foreach(v => spark.catalog.dropGlobalTempView(v))
    val classicOpt = org.apache.spark.sql.sparky.SparkSessionCompat.asClassic(spark)
    classicOpt.foreach { classic =>
      (tempFunctions -- before.tempFunctions).foreach(fn => classic.sessionState.catalog.dropTempFunction(fn, ignoreIfNotExists = true))
    }
    (tables -- before.tables).filter { case (db, _) => before.databases.contains(db) }.foreach { case (db, t) =>
      spark.sql(s"DROP TABLE IF EXISTS `$db`.`$t`")
    }
    (databases -- before.databases).foreach(db => spark.sql(s"DROP DATABASE IF EXISTS `$db` CASCADE"))
    classicOpt.foreach { classic =>
      v2Catalogs.foreach { case (catName, nowCat) =>
        val beforeCat = before.v2Catalogs.getOrElse(catName, V2CatalogState.empty)
        V2CatalogState.dropAddedSince(classic, catName, nowCat, beforeCat)
      }
    }
    val targetDb = if (before.currentDatabase.nonEmpty && before.databases.contains(before.currentDatabase)) before.currentDatabase else "default"
    if (spark.catalog.currentDatabase != targetDb) spark.sql(s"USE `$targetDb`")
  }
}

private[testkit] final case class V2CatalogState(
    namespaces: Set[Seq[String]],
    tables: Set[(Seq[String], String)])

private[testkit] object V2CatalogState {
  val empty: V2CatalogState = V2CatalogState(Set.empty, Set.empty)
  private val CatalogPrefix = "spark.sql.catalog."

  def discoverCatalogNames(classic: org.apache.spark.sql.sparky.SparkSessionCompat.ClassicSession): Seq[String] = {
    classic.sparkContext.getConf.getAll.collect {
      case (k, _) if k.startsWith(CatalogPrefix) =>
        val rest = k.stripPrefix(CatalogPrefix)
        if (!rest.contains('.') && rest != "spark_catalog") Some(rest) else None
    }.flatten.distinct.sorted.toSeq
  }

  def snapshotAll(classic: org.apache.spark.sql.sparky.SparkSessionCompat.ClassicSession): Map[String, V2CatalogState] = {
    discoverCatalogNames(classic).flatMap { name =>
      try {
        val plugin = classic.sessionState.catalogManager.catalog(name)
        Some(name -> snapshotCatalog(plugin))
      } catch {
        case NonFatal(_) => None
      }
    }.toMap
  }

  private def snapshotCatalog(plugin: CatalogPlugin): V2CatalogState = {
    val namespaces = mutable.Set.empty[Seq[String]]
    plugin match {
      case nsCat: SupportsNamespaces =>
        def walk(parent: Array[String]): Unit = {
          val children = try nsCat.listNamespaces(parent) catch { case NonFatal(_) => Array.empty[Array[String]] }
          children.foreach { child =>
            val seq = child.toSeq
            if (namespaces.add(seq)) walk(child)
          }
        }
        val roots = try nsCat.listNamespaces() catch { case NonFatal(_) => Array.empty[Array[String]] }
        roots.foreach { root =>
          val seq = root.toSeq
          if (namespaces.add(seq)) walk(root)
        }
      case _ =>
    }
    val tables = mutable.Set.empty[(Seq[String], String)]
    plugin match {
      case tableCat: TableCatalog =>
        namespaces.foreach { ns =>
          val idents = try tableCat.listTables(ns.toArray) catch { case NonFatal(_) => Array.empty[Identifier] }
          idents.foreach(id => tables += (id.namespace().toSeq -> id.name()))
        }
      case _ =>
    }
    V2CatalogState(namespaces.toSet, tables.toSet)
  }

  def dropAddedSince(
      classic: org.apache.spark.sql.sparky.SparkSessionCompat.ClassicSession,
      catName: String,
      now: V2CatalogState,
      before: V2CatalogState): Unit = {
    val addedTables = now.tables -- before.tables
    val addedNamespaces = now.namespaces -- before.namespaces
    if (addedTables.isEmpty && addedNamespaces.isEmpty) return

    val plugin = try classic.sessionState.catalogManager.catalog(catName) catch { case NonFatal(_) => return }
    plugin match {
      case tableCat: TableCatalog =>
        addedTables.foreach { case (ns, name) =>
          try tableCat.dropTable(Identifier.of(ns.toArray, name))
          catch { case NonFatal(_) => () }
        }
      case _ =>
    }
    plugin match {
      case nsCat: SupportsNamespaces =>
        // Drop deepest namespaces first so parent namespaces are empty when dropped.
        addedNamespaces.toSeq.sortBy(ns => -ns.length).foreach { ns =>
          try nsCat.dropNamespace(ns.toArray, true)
          catch { case NonFatal(_) => () }
        }
      case _ =>
    }
  }
}

private[testkit] object CatalogState {
  val empty: CatalogState = CatalogState(Set.empty, Set.empty, Set.empty, Set.empty, Set.empty, "")

  /** From the session catalog and v2 catalogs directly (no SQL queries or Dataset decoding). */
  def of(spark: SparkSession): CatalogState = org.apache.spark.sql.sparky.SparkSessionCompat.asClassic(spark) match {
    case Some(classic) =>
      val catalog = classic.sessionState.catalog
      val dbs = catalog.listDatabases().toSet
      val tables = dbs.toSeq.flatMap(db => catalog.listTables(db, "*", includeLocalTempViews = false))
        .flatMap(t => t.database.map(_ -> t.table)).toSet
      val views = catalog.listLocalTempViews("*").map(_.table).toSet
      val globalViews = classic.sharedState.globalTempViewManager.listViewNames("*").toSet
      val tempFunctions = catalog.listFunctions(catalog.getCurrentDatabase, "*").collect {
        case (id, "USER") if id.database.isEmpty => id.funcName
      }.toSet
      val v2 = V2CatalogState.snapshotAll(classic)
      CatalogState(dbs, tables, views, globalViews, tempFunctions, catalog.getCurrentDatabase, v2)
    case other =>
      throw new UnsupportedOperationException(
        s"sparky-testkit: catalog isolation requires a classic SparkSession, got ${other.getClass.getName}")
  }
}

/** Delta calls, in their own object so the testkit loads without delta-spark on the classpath. */
private[testkit] object DeltaHooks {
  def clearCache(): Unit = org.apache.spark.sql.delta.DeltaLog.clearCache()
}
