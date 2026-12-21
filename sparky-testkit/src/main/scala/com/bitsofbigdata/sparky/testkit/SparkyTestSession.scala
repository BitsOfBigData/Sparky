package com.bitsofbigdata.sparky.testkit

import java.util.Optional

import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{ComponentSupport, Profile, ProfileLevel, SparkConfGroups, SparkyComponents, SparkyProfiles, SparkySession}
import org.apache.spark.sql.SparkSession

/**
 * Optional: one shared SparkSession per test JVM (one SparkContext per JVM), whose profile can be
 * switched from the build without touching the tests. If you already create your own session,
 * you do not need this: use `SparkySession.builder()` there instead of `SparkSession.builder()`.
 *
 * {{{
 *   lazy val spark: SparkSession = SparkyTestSession.getOrCreate()
 * }}}
 *
 * Follows the same profile selection rule as [[SparkySession.builder]]:
 *  - `getOrCreate()` (no profile named) reads `-Dsparky.profile` / `SPARKY_PROFILE`, defaulting to
 *    `planRewrites` (`stock` is a real profile using `local[*]` and active component wiring).
 *  - `getOrCreate(profile)` uses `profile` as given — pass a fixed profile (`SparkyProfiles.patchedEngine()`)
 *    to pin it, or `SparkyProfiles.envConfigured(...)` to let the environment override the default.
 *
 * Defaults: session time zone UTC, no UI, plus [[TestStorage.sparkSettings]]; `conf` wins.
 * The first call creates the session; a later call with another profile or conflicting settings
 * fails instead of silently getting a different session (for settings of a single test use
 * `Isolation.withConf`).
 */
@com.bitsofbigdata.sparky.Experimental
object SparkyTestSession {

  val ProfileProperty    = SparkyProfiles.ProfileProperty
  val ProfileEnvVar      = SparkyProfiles.ProfileEnvVar
  val ComponentsProperty = "sparky.components"
  val ComponentsEnvVar   = "SPARKY_COMPONENTS"
  val Stock              = ProfileLevel.STOCK.profileName()

  val DefaultSettings: Map[String, String] = Map(
    "spark.sql.session.timeZone" -> "UTC",
    "spark.ui.enabled"           -> "false"
  )

  private def loader: ClassLoader =
    Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)

  private val DeltaExtensionClass   = "io.delta.sql.DeltaSparkSessionExtension"
  private val IcebergExtensionClass = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"

  def deltaAvailable: Boolean =
    try { Class.forName(DeltaExtensionClass, false, loader); true }
    catch { case NonFatal(_) | _: LinkageError => false }

  def icebergAvailable: Boolean =
    try { Class.forName(IcebergExtensionClass, false, loader); true }
    catch { case NonFatal(_) | _: LinkageError => false }

  /** Default components detected from the classpath when not overridden via `-Dsparky.components`. */
  def defaultComponents: Seq[SparkyComponents] =
    ComponentSupport.autoDetect().components

  /**
   * Default profile for `getOrCreate()`: reads `-Dsparky.profile` / `SPARKY_PROFILE` (default
   * `planRewrites`), with `-Dsparky.components` / `SPARKY_COMPONENTS` if set, else `AUTO_DETECT`.
   */
  def defaultProfile: Profile = {
    val base = sys.props.get(ComponentsProperty).orElse(sys.env.get(ComponentsEnvVar)) match {
      case Some(components) => SparkyProfiles.fromName(ProfileLevel.PLAN_REWRITES.profileName(), components)
      case None             => SparkyProfiles.planRewrites()
    }
    SparkyProfiles.envConfigured(base)
  }

  /**
   * A profile by level name (e.g. `planRewrites`, `stock`), with the components of
   * `-Dsparky.components` / `SPARKY_COMPONENTS`, else auto-detected from the classpath.
   */
  def profileNamed(name: String): Profile =
    sys.props.get(ComponentsProperty).orElse(sys.env.get(ComponentsEnvVar)) match {
      case Some(components) => SparkyProfiles.fromName(name, components)
      case None             => SparkyProfiles.fromName(name, SparkyComponents.AUTO_DETECT.name())
    }

  private var session: SparkSession = _
  @volatile private var activeState: Option[Profile] = None
  private var createdConf: Map[String, String] = Map.empty

  private[testkit] def stopOwned(root: SparkSession): Unit = synchronized {
    try root.stop()
    finally if (session eq root) {
      session = null
      activeState = None
      createdConf = Map.empty
    }
  }

  def profile: Option[Profile] = activeState

  /** Java-friendly [[profile]]. */
  def activeProfile(): Optional[Profile] =
    profile.map(Optional.of[Profile]).getOrElse(Optional.empty[Profile]())

  def isStock: Boolean = activeState match {
    case Some(p) => p.level == ProfileLevel.STOCK
    case None    => defaultProfile.level == ProfileLevel.STOCK
  }

  /** The JVM's session, created on first use with `profile` and `DefaultSettings ++ conf`. */
  def getOrCreate(profile: Profile, conf: Map[String, String]): SparkSession = synchronized {
    require(profile != null, "sparky-testkit: profile must not be null")
    if (session == null || session.sparkContext.isStopped) {
      val effective = SparkConfGroups.merge(DefaultSettings ++ TestStorage.sparkSettings, conf)
      session = create(profile, effective)
      activeState = Some(profile)
      createdConf = conf
    } else {
      val active = activeState.get
      if (profile != active)
        throw new IllegalStateException(
          s"sparky-testkit: this JVM's session runs $active, a caller asks for $profile; " +
            "callers sharing a JVM must use the same profile (or omit .profile(...) / use SparkyProfiles.envConfigured(...))")
      val differing = conf.filter { case (k, v) =>
        if (k == SparkConfGroups.SqlExtensions) {
          val activeExts = session.conf.getOption(k).toSeq.flatMap(_.split(',')).map(_.trim).toSet
          val wantedExts = v.split(',').map(_.trim).filter(_.nonEmpty).toSet
          !wantedExts.subsetOf(activeExts)
        } else {
          !createdConf.get(k).contains(v) && !session.conf.getOption(k).contains(v)
        }
      }
      if (differing.nonEmpty)
        throw new IllegalStateException(
          s"sparky-testkit: this JVM's session was created with other settings than ${differing.mkString(", ")}; " +
            "pass the same settings everywhere, or use Isolation.withConf for runtime settings of one test")
    }
    session
  }

  def getOrCreate(profile: Profile): SparkSession = getOrCreate(profile, Map.empty[String, String])

  def getOrCreate(): SparkSession = getOrCreate(defaultProfile, Map.empty[String, String])

  /** For Java. */
  def getOrCreate(conf: java.util.Map[String, String]): SparkSession =
    getOrCreate(defaultProfile, conf.asScala.toMap)

  /** For Java. */
  def getOrCreate(profile: Profile, conf: java.util.Map[String, String]): SparkSession =
    getOrCreate(Option(profile).getOrElse(defaultProfile), conf.asScala.toMap)

  private def create(profile: Profile, conf: Map[String, String]): SparkSession = {
    if (profile.level != ProfileLevel.STOCK) {
      profile.components.foreach(c => ComponentSupport.find(c).foreach(_.validateEnvironment()))
    }
    SparkySession.builder()
      .profile(profile)
      .appName(if (profile.level == ProfileLevel.STOCK) "sparky-testkit-stock" else "sparky-testkit")
      .config(conf)
      .getOrCreate()
  }
}
