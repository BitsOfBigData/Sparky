package com.bitsofbigdata.sparky.testkit

import java.util.Optional

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{ComponentSupport, Profile, SparkConfGroups, SparkyComponents, SparkyProfiles, SparkySession}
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
 * The profile comes from `-Dsparky.profile` or `SPARKY_PROFILE` (with `-Dsparky.components` or
 * `SPARKY_COMPONENTS`) when set, else from the caller (default `planRewrites`, with `DELTA_LAKE`
 * when delta-spark is on the classpath). `stock` runs Spark and Delta defaults (`local[*]`), to
 * compare with stock behaviour. Defaults: session time zone UTC, no UI, plus
 * [[TestStorage.sparkSettings]]; `conf` wins. The first call creates the session; a later call with
 * another profile or conflicting settings fails instead of silently getting a different session
 * (for settings of a single test use `Isolation.withConf`).
 */
object SparkyTestSession {

  val ProfileProperty    = "sparky.profile"
  val ProfileEnvVar      = "SPARKY_PROFILE"
  val ComponentsProperty = "sparky.components"
  val ComponentsEnvVar   = "SPARKY_COMPONENTS"
  val Stock              = "stock"

  val DefaultSettings: Map[String, String] = Map(
    "spark.sql.session.timeZone" -> "UTC",
    "spark.ui.enabled"           -> "false"
  )

  private def loader: ClassLoader =
    Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)

  private val DeltaExtensionClass   = "io.delta.sql.DeltaSparkSessionExtension"
  private val DeltaCatalogClass     = "org.apache.spark.sql.delta.catalog.DeltaCatalog"
  private val IcebergExtensionClass = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
  private val IcebergCatalogClass   = "org.apache.iceberg.spark.SparkSessionCatalog"

  def deltaAvailable: Boolean =
    try { Class.forName(DeltaExtensionClass, false, loader); true }
    catch { case NonFatal(_) | _: LinkageError => false }

  def icebergAvailable: Boolean =
    try { Class.forName(IcebergExtensionClass, false, loader); true }
    catch { case NonFatal(_) | _: LinkageError => false }

  /** Default components detected from the classpath when not overridden via `-Dsparky.components`. */
  def defaultComponents: Seq[SparkyComponents] =
    ComponentSupport.autoDetect().components

  /** `planRewrites`, with components auto-detected from the classpath. */
  def defaultProfile: Profile = SparkyProfiles.planRewrites()

  private def propOrEnv(prop: String, env: String): Option[String] =
    sys.props.get(prop).orElse(sys.env.get(env)).map(_.trim).filter(_.nonEmpty)

  /** The profile the system properties / env vars ask for: `None` if unset, `Some(None)` for stock. */
  def requestedBySystem: Option[Option[Profile]] =
    propOrEnv(ProfileProperty, ProfileEnvVar).map {
      case p if p.equalsIgnoreCase(Stock) => None
      case p                              => Some(profileNamed(p))
    }

  /**
   * A profile by level name (e.g. `planRewrites`), with the components of `-Dsparky.components` /
   * `SPARKY_COMPONENTS`, else auto-detected from the classpath.
   */
  def profileNamed(name: String): Profile =
    sys.props.get(ComponentsProperty).orElse(sys.env.get(ComponentsEnvVar)) match {
      case Some(components) => SparkyProfiles.fromName(name, components)
      case None             => SparkyProfiles.fromName(name, SparkyComponents.AUTO_DETECT.name())
    }

  private var session: SparkSession = _
  @volatile private var activeState: Option[Option[Profile]] = None
  private var createdConf: Map[String, String] = Map.empty

  /** The profile of the JVM's session (`None`: stock). Valid once the session exists. */
  def profile: Option[Profile] = activeState.flatten

  /** Java-friendly [[profile]]. */
  def activeProfile(): Optional[Profile] =
    profile.map(Optional.of[Profile]).getOrElse(Optional.empty[Profile]())

  def isStock: Boolean = activeState match {
    case Some(None)    => true
    case Some(Some(_)) => false
    case None          => requestedBySystem.contains(None)
  }

  /** The JVM's session, created on first use with `profile` and `DefaultSettings ++ conf`. */
  def getOrCreate(profile: Profile, conf: Map[String, String]): SparkSession = synchronized {
    val wanted = requestedBySystem.getOrElse(Some(profile))
    if (session == null || session.sparkContext.isStopped) {
      val effective = SparkConfGroups.merge(DefaultSettings ++ TestStorage.sparkSettings, conf)
      session = create(wanted, effective)
      activeState = Some(wanted)
      createdConf = conf
    } else {
      val active = activeState.get
      if (wanted != active)
        throw new IllegalStateException(
          s"sparky-testkit: this JVM's session runs ${describe(active)}, a caller asks for ${describe(wanted)}; " +
            "callers sharing a JVM must use the same profile (or set -Dsparky.profile / SPARKY_PROFILE for all of them)")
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

  private def describe(p: Option[Profile]): String = p.map(_.toString).getOrElse(Stock)

  private def create(profile: Option[Profile], conf: Map[String, String]): SparkSession = profile match {
    case Some(p) =>
      p.components.foreach(c => ComponentSupport.find(c).foreach(_.validateEnvironment()))
      SparkySession.builder().profile(p).appName("sparky-testkit").config(conf).getOrCreate()
    case None =>
      val stockWh = TestPaths.newLocalDir("stock-warehouse").toUri.toString
      val b = SparkSession.builder().appName("sparky-testkit-stock").master("local[*]")
        .config("spark.sql.warehouse.dir", stockWh)
      val requestedComps = sys.props.get(ComponentsProperty).orElse(sys.env.get(ComponentsEnvVar))
        .map(_.split(',').map(_.trim.toUpperCase(java.util.Locale.ROOT)).filter(_.nonEmpty).toSet)
      val useIceberg = requestedComps.map(_.contains(SparkyComponents.ICEBERG.name)).getOrElse(icebergAvailable && !deltaAvailable)
      val useDelta = requestedComps.map(_.contains(SparkyComponents.DELTA_LAKE.name)).getOrElse(deltaAvailable && !useIceberg)
      val wiring =
        if (useIceberg) {
          val base = ComponentSupport.find(SparkyComponents.ICEBERG).flatMap(_.stockWiringGroup).map(_.settings).getOrElse(
            Map(
              "spark.sql.extensions"            -> IcebergExtensionClass,
              "spark.sql.catalog.spark_catalog" -> IcebergCatalogClass,
              "spark.sql.catalog.spark_catalog.type" -> "hadoop"
            ))
          base + ("spark.sql.catalog.spark_catalog.warehouse" -> stockWh)
        } else if (useDelta) {
          ComponentSupport.find(SparkyComponents.DELTA_LAKE).flatMap(_.stockWiringGroup).map(_.settings).getOrElse(
            Map(
              "spark.sql.extensions"            -> DeltaExtensionClass,
              "spark.sql.catalog.spark_catalog" -> DeltaCatalogClass
            ))
        } else Map.empty[String, String]
      val merged = SparkConfGroups.merge(wiring, conf)
      merged.foreach { case (k, v) => b.config(k, v) }
      b.getOrCreate()
  }
}
