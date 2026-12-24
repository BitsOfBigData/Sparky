package com.bitsofbigdata.sparky

import java.nio.file.{Files, Path}
import java.util.Optional

import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import org.apache.spark.SparkConf
import org.apache.spark.sparky.SparkInternals
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.slf4j.LoggerFactory

/**
 * Entry point: a `SparkSession` running a Sparky [[Profile]].
 *
 * {{{
 *   val spark = SparkySession.builder()
 *     .config("spark.sql.session.timeZone", "UTC")
 *     .getOrCreate()
 * }}}
 *
 * Profile selection follows one rule: if you name a profile in code (`.profile(SparkyProfiles.patchedEngine())`),
 * that is the one you get; if you don't (or if you pass `SparkyProfiles.envConfigured(default)`),
 * `-Dsparky.profile` / `SPARKY_PROFILE` decides, defaulting to `planRewrites`.
 *
 * Sparky only modifies sessions created through `SparkySession.builder()`; plain
 * `SparkSession.builder()` sessions are untouched. If code under test calls
 * `SparkSession.builder().getOrCreate()` itself, create the Sparky session first so Spark returns
 * the existing session.
 */
@com.bitsofbigdata.sparky.Stable
object SparkySession {

  private val log = LoggerFactory.getLogger(getClass)

  def builder(): Builder = new Builder

  /** The profile of `session` (from `spark.sparky.profile`), if it runs one. */
  def profileOf(session: SparkSession): Option[Profile] =
    session.conf.getOption(SparkyConf.Profile).map { name =>
      SparkyProfiles.fromName(name, session.conf.getOption(SparkyConf.Components).getOrElse(""))
    }

  /** Java-friendly [[profileOf]]. */
  def profileOfAsJava(session: SparkSession): Optional[Profile] =
    profileOf(session).map(Optional.of[Profile]).getOrElse(Optional.empty[Profile]())

  private[sparky] def fixedProfileEnvWarning(profile: Profile): Option[String] =
    if (profile.envConfigured) None
    else {
      SparkyProfiles.envProfileRequest.collect {
        case (envLevel, source) if envLevel != profile.level =>
          s"sparky: $source requests profile '${envLevel.profileName()}', but code fixed profile '${profile.name}'; " +
            s"keeping '${profile.name}' (use SparkyProfiles.envConfigured(...) or omit .profile(...) to let the environment choose)"
      }
    }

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

  @com.bitsofbigdata.sparky.Stable
  final class Builder private[SparkySession] {
    private var explicitProfile: Option[Profile] = None
    private var appName                          = "sparky"
    private var extraConfigs                     = Map.empty[String, String]
    private var extensionsCallbacks              = Vector.empty[SparkSessionExtensions => Unit]

    /**
     * The profile to run. Without `.profile(...)`, `-Dsparky.profile` / `SPARKY_PROFILE` decides,
     * falling back to `SparkyProfiles.planRewrites()` (with `AUTO_DETECT`).
     */
    def profile(p: Profile): Builder = {
      require(p != null, "sparky: profile must not be null")
      explicitProfile = Some(p)
      this
    }

    def appName(name: String): Builder = { appName = name; this }

    /**
     * Kept as given, like any [[config]], so `SparkSession.builder()` -> `SparkySession.builder()`
     * is the whole change. The profile's one-partition settings stay, so `local[*]` only adds
     * task slots (useful for tests that run at the same time); non-stock profiles default to `local[1]`,
     * and `stock` defaults to `local[*]`.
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
      val profile = resolveProfile()

      val existingSession = SparkSession.getDefaultSession.filterNot(_.sparkContext.isStopped)
      existingSession.foreach { existing =>
        if (!profile.isActiveIn(existing)) {
          val running = profileOf(existing).map(_.toString).getOrElse("no Sparky profile")
          throw new IllegalStateException(
            s"sparky: this JVM already has a SparkSession with $running, requested $profile; " +
              "create the Sparky session first (only one SparkContext per JVM, the first getOrCreate wins)")
        }
      }

      if (existingSession.isEmpty) {
        fixedProfileEnvWarning(profile).foreach(log.warn)
        if (profile.autoDetectConflicts.size > 1) {
          ComponentSupport.logConflict(profile.level, AutoDetectResult(profile.components, profile.autoDetectConflicts))
        }
        val mode = if (profile.autoDetected) "auto-detected components" else "components"
        val loaded = if (profile.components.isEmpty) "none" else profile.components.map(_.name()).mkString(", ")
        log.info(s"sparky: starting session with profile ${profile.name} (from ${profile.sourceDescription}; $mode: $loaded)")
      }

      val defaultMaster = if (profile.level == ProfileLevel.STOCK) "local[*]" else "local[1]"
      var options = Map("spark.app.name" -> appName)
      if (!profile.settings.contains("spark.master")) options += "spark.master" -> defaultMaster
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
        // Sparky registers its own extensions explicitly here so plain SparkSession.builder() stays untouched.
        if (profile.level != ProfileLevel.STOCK) {
          b.withExtensions(ext => new SparkyExtensions().apply(ext))
          // Sessions from newSession() start with a stock state; see installLate.
          b.withExtensions(_.injectResolutionRule { session =>
            org.apache.spark.sql.sparky.SparkSessionCompat.asClassic(session)
              .foreach(org.apache.spark.sql.internal.SparkyFastSessionStateInstaller.installLate)
            NoopRule
          })
        }
        b.withExtensions(ComponentSupport.registerAllAlwaysOnExtensions)
        extensionsCallbacks.foreach(b.withExtensions)
        val session = b.getOrCreate()
        val wantsFastRuleExec =
          options.get(SparkyConf.FastRuleExecEnabled).exists(_.equalsIgnoreCase("true"))
        if (wantsFastRuleExec) {
          org.apache.spark.sql.sparky.SparkSessionCompat.asClassic(session).foreach { classic =>
            org.apache.spark.sql.internal.SparkyFastSessionStateInstaller.install(classic)
          }
        }
        val needsExtensions =
          options.get(SparkyConf.SingleStageEnabled).exists(_.equalsIgnoreCase("true")) ||
            options.get(SparkyConf.TypedArrayFixEnabled).exists(_.equalsIgnoreCase("true"))
        if (needsExtensions && !SparkyExtensions.isInstalled(session)) {
          throw new IllegalStateException(
            "sparky: SparkyExtensions were not installed on the session; create the session with SparkySession.builder()")
        }
        session
      } catch {
        case NonFatal(e) =>
          createdInline.foreach(sc => try sc.stop() catch { case NonFatal(se) => e.addSuppressed(se) })
          throw e
      }
    }

    private def resolveProfile(): Profile = explicitProfile match {
      case None =>
        val (level, source) = SparkyProfiles.envProfileRequest.getOrElse((ProfileLevel.PLAN_REWRITES, "default"))
        SparkyProfiles.resolveAutoDetect(level, extraConfigs, envConfigured = true, sourceDescription = source)
      case Some(p) if p.autoDetected && p.autoDetectConflicts.nonEmpty && extraConfigs.nonEmpty =>
        val reResolved = SparkyProfiles.resolveAutoDetect(
          p.level,
          extraConfigs,
          p.explicitComponents,
          envConfigured = p.envConfigured,
          sourceDescription = p.sourceDescription)
        if (reResolved.autoDetectConflicts.isEmpty) {
          val added = reResolved.groups.filterNot(g => p.groups.exists(_.name == g.name))
          val merged = (p.groups ++ added).filterNot(g => p.droppedGroups.contains(g.name))
          new Profile(
            p.level,
            reResolved.components,
            merged,
            autoDetected = true,
            autoDetectConflicts = Nil,
            envConfigured = p.envConfigured,
            sourceDescription = p.sourceDescription,
            explicitComponents = p.explicitComponents,
            droppedGroups = p.droppedGroups,
            addedGroups = p.addedGroups)
        } else p
      case Some(p) => p
    }
  }
}

private object NoopRule extends org.apache.spark.sql.catalyst.rules.Rule[org.apache.spark.sql.catalyst.plans.logical.LogicalPlan] {
  override def apply(plan: org.apache.spark.sql.catalyst.plans.logical.LogicalPlan): org.apache.spark.sql.catalyst.plans.logical.LogicalPlan = plan
}
