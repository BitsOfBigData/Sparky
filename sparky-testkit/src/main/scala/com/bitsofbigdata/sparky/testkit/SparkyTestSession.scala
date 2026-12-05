package com.bitsofbigdata.sparky.testkit

import java.nio.file.Files

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{Profile, SparkyComponents, SparkyProfiles, SparkySession}
import com.bitsofbigdata.sparky.delta.DeltaConfGroups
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
 * The profile comes from `-Dsparky.profile` (with `-Dsparky.components`) when set, else from the
 * caller (default `planRewrites`, with `DELTA_LAKE` when delta-spark is on the classpath).
 * `-Dsparky.profile=stock` runs Spark and Delta defaults (`local[*]`), to compare with stock
 * behaviour. Defaults: session time zone UTC, no UI, plus [[TestStorage.sparkSettings]]; `conf`
 * wins. The first call creates the session; a later call with another profile or other settings
 * fails instead of silently getting a session that differs from what it asked for (for settings
 * of a single test use `Isolation.withConf`).
 */
object SparkyTestSession {

  val ProfileProperty    = "sparky.profile"
  val ComponentsProperty = "sparky.components"
  val Stock              = "stock"

  val DefaultSettings: Map[String, String] = Map(
    "spark.sql.session.timeZone" -> "UTC",
    "spark.ui.enabled"           -> "false"
  )

  lazy val deltaAvailable: Boolean =
    try { Class.forName(DeltaConfGroups.DeltaExtension, false, getClass.getClassLoader); true }
    catch { case NonFatal(_) | _: LinkageError => false }

  /** `planRewrites`, with `DELTA_LAKE` when delta-spark is on the classpath. */
  def defaultProfile: Profile =
    if (deltaAvailable) SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE) else SparkyProfiles.planRewrites()

  /** The profile the system properties ask for: `None` if unset, `Some(None)` for stock. */
  def requestedBySystem: Option[Option[Profile]] =
    sys.props.get(ProfileProperty).map(_.trim).filter(_.nonEmpty).map {
      case p if p.equalsIgnoreCase(Stock) => None
      case p                              => Some(profileNamed(p))
    }

  /**
   * A profile by level name (e.g. `planRewrites`), with the components of `-Dsparky.components`,
   * else `DELTA_LAKE` when delta-spark is on the classpath.
   */
  def profileNamed(name: String): Profile = {
    val components = sys.props.get(ComponentsProperty)
      .getOrElse(if (deltaAvailable) SparkyComponents.DELTA_LAKE.name else "")
    SparkyProfiles.fromName(name, components)
  }

  private var session: SparkSession = _
  @volatile private var active: Option[Profile] = None

  /** The profile of the JVM's session (`None`: stock). Valid once the session exists. */
  def profile: Option[Profile] = active

  def isStock: Boolean = active.isEmpty

  /** The JVM's session, created on first use with `profile` and `DefaultSettings ++ conf`. */
  def getOrCreate(profile: Profile, conf: Map[String, String]): SparkSession = synchronized {
    val wanted = requestedBySystem.getOrElse(Some(profile))
    if (session == null || session.sparkContext.isStopped) {
      session = create(wanted, DefaultSettings ++ TestStorage.sparkSettings ++ conf)
      active = wanted
    } else {
      if (wanted != active)
        throw new IllegalStateException(
          s"sparky-testkit: this JVM's session runs ${describe(active)}, a caller asks for ${describe(wanted)}; " +
            "callers sharing a JVM must use the same profile (or set -Dsparky.profile for all of them)")
      val differing = conf.filter { case (k, v) => !session.conf.getOption(k).contains(v) }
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
  def getOrCreate(profile: Profile, conf: java.util.Map[String, String]): SparkSession =
    getOrCreate(Option(profile).getOrElse(defaultProfile), conf.asScala.toMap)

  private def describe(p: Option[Profile]): String = p.map(_.toString).getOrElse(Stock)

  private def create(profile: Option[Profile], conf: Map[String, String]): SparkSession = profile match {
    case Some(p) =>
      DeltaConfGroups.assertNoTestingFlags()
      SparkySession.builder().profile(p).appName("sparky-testkit").config(conf).getOrCreate()
    case None =>
      val b = SparkSession.builder().appName("sparky-testkit-stock").master("local[*]")
        .config("spark.sql.warehouse.dir", Files.createTempDirectory("stock-warehouse").toUri.toString)
      if (deltaAvailable) DeltaConfGroups.wiring.settings.foreach { case (k, v) => b.config(k, v) }
      conf.foreach { case (k, v) => b.config(k, v) }
      b.getOrCreate()
  }
}
