package com.bitsofbigdata.sparky

import java.nio.file.{Files, Path}
import java.util.Optional

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.spark.SparkConf
import org.apache.spark.sparky.SparkInternals
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}

/**
 * Entry point: a `SparkSession` running a Sparky [[Profile]].
 *
 * {{{
 *   val spark = SparkySession.builder()
 *     .profile(SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE))
 *     .config("spark.sql.session.timeZone", "UTC")
 *     .getOrCreate()
 * }}}
 *
 * Only one SparkContext exists per JVM and the first `getOrCreate` wins, so create the Sparky
 * session before anything else creates one; [[Builder.getOrCreate]] fails loudly when an existing
 * session runs another profile.
 */
object SparkySession {

  def builder(): Builder = new Builder

  /** The profile of `session` (from `spark.sparky.profile`), if it runs one. */
  def profileOf(session: SparkSession): Option[Profile] =
    session.conf.getOption(SparkyConf.Profile).map { name =>
      SparkyProfiles.fromName(name, session.conf.getOption(SparkyConf.Components).getOrElse(""))
    }

  /** Java-friendly [[profileOf]]. */
  def profileOfAsJava(session: SparkSession): Optional[Profile] =
    profileOf(session).map(Optional.of[Profile]).getOrElse(Optional.empty[Profile]())

  private def newTempWarehouse(): String = {
    val dir = Files.createTempDirectory("sparky-warehouse-")
    if (!sys.props.get("sparky.keepTestDirs").contains("true") && !sys.env.get("SPARKY_KEEP_TEST_DIRS").contains("true"))
      Runtime.getRuntime.addShutdownHook(new Thread(() => deleteRecursively(dir)))
    dir.toUri.toString
  }

  private def deleteRecursively(p: Path): Unit =
    if (Files.exists(p)) {
      val s = Files.walk(p)
      try s.sorted(java.util.Comparator.reverseOrder()).forEach(f => Files.deleteIfExists(f))
      finally s.close()
    }

  final class Builder private[SparkySession] {
    private var profile: Profile             = SparkyProfiles.planRewrites()
    private var appName                      = "sparky"
    private var extraConfigs                 = Map.empty[String, String]
    private var extensionsCallbacks          = Vector.empty[SparkSessionExtensions => Unit]

    /** The profile to run; default `SparkyProfiles.planRewrites()`. */
    def profile(p: Profile): Builder = { profile = p; this }

    def appName(name: String): Builder = { appName = name; this }

    /**
     * Kept as given, like any [[config]], so `SparkSession.builder()` -> `SparkySession.builder()`
     * is the whole change. The profile's one-partition settings stay, so `local[*]` only adds
     * task slots (useful for tests that run at the same time); the profile's own default is `local[1]`.
     */
    def master(master: String): Builder = config("spark.master", master)

    /** Applied after the profile, so it wins (`spark.sql.extensions` lists are concatenated). */
    def config(key: String, value: String): Builder = { extraConfigs = SparkConfGroups.merge(extraConfigs, Map(key -> value)); this }

    def config(key: String, value: Long): Builder = config(key, value.toString)

    def config(key: String, value: Double): Builder = config(key, value.toString)

    def config(key: String, value: Boolean): Builder = config(key, value.toString)

    def config(conf: SparkConf): Builder = config(conf.getAll.toMap)

    def config(settings: Map[String, String]): Builder = { extraConfigs = SparkConfGroups.merge(extraConfigs, settings); this }

    def config(settings: java.util.Map[String, String]): Builder = config(settings.asScala.toMap)

    /** Drop-in parity with `SparkSession.Builder.config(java.util.Map[String, Any])`. */
    def configMap(settings: java.util.Map[String, AnyRef]): Builder =
      config(settings.asScala.map { case (k, v) => k -> String.valueOf(v) }.toMap)

    /** Drop-in parity with `SparkSession.Builder.withExtensions`. */
    def withExtensions(f: SparkSessionExtensions => Unit): Builder = { extensionsCallbacks :+= f; this }

    /**
     * The JVM's session, created on the first call. Thread-safe: callers on several threads (e.g.
     * test suites running at the same time) get the same SparkContext instead of racing to build two.
     */
    def getOrCreate(): SparkSession = SparkySession.synchronized {
      val existingSession = SparkSession.getDefaultSession.filterNot(_.sparkContext.isStopped)
      existingSession.foreach { existing =>
        if (!profile.isActiveIn(existing)) {
          val running = profileOf(existing).map(_.toString).getOrElse("no Sparky profile")
          throw new IllegalStateException(
            s"sparky: this JVM already has a SparkSession with $running, requested $profile; " +
              "create the Sparky session first (only one SparkContext per JVM, the first getOrCreate wins)")
        }
      }
      var options = Map("spark.app.name" -> appName)
      if (!profile.settings.contains("spark.master")) options += "spark.master" -> "local[1]"
      options = SparkConfGroups.merge(SparkConfGroups.merge(options, profile.settings), extraConfigs)
      if (existingSession.isEmpty && !options.contains("spark.sql.warehouse.dir")) {
        options += "spark.sql.warehouse.dir" -> newTempWarehouse()
      }
      options = profile.components.foldLeft(options)((opts, c) => ComponentSupport(c).adjustOptions(opts))
      // The session builder adopts a running SparkContext, so create the inline-capable one first
      // with every setting (static SQL settings such as spark.sql.extensions are read from it).
      val createdInline: Option[InlineSparkContext] =
        if (profile.needsInlineContext && existingSession.isEmpty && SparkInternals.activeContext.isEmpty) {
          Some(new InlineSparkContext(new SparkConf().setAll(options)))
        } else None
      try {
        val b = SparkSession.builder()
        options.foreach { case (k, v) => b.config(k, v) }
        extensionsCallbacks.foreach(b.withExtensions)
        // The rules come from SparkyExtensions, which Spark loads through ServiceLoader.
        val session = b.getOrCreate()
        val needsExtensions =
          options.get(SparkyConf.SingleStageEnabled).exists(_.equalsIgnoreCase("true")) ||
            options.get(SparkyConf.TypedArrayFixEnabled).exists(_.equalsIgnoreCase("true"))
        if (needsExtensions && !SparkyExtensions.isInstalled(session)) {
          throw new IllegalStateException(
            "sparky: SparkyExtensions were not loaded into the session; is META-INF/services/" +
              "org.apache.spark.sql.SparkSessionExtensionsProvider of sparky-core on the classpath (shaded jars " +
              "must merge service files) and spark.sql.extensions.test.loadFromCp left at true?")
        }
        session
      } catch {
        case NonFatal(e) =>
          createdInline.foreach(sc => try sc.stop() catch { case NonFatal(se) => e.addSuppressed(se) })
          throw e
      }
    }
  }
}
