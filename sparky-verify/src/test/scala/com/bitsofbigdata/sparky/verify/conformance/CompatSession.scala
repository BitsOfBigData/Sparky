package com.bitsofbigdata.sparky.verify.conformance

import java.nio.file.Files

import com.bitsofbigdata.sparky.{ComponentSupport, InlineSparkContext, JobStats, Profile, ProfileLevel, SparkyConf, SparkyExtensions}
import org.apache.spark.sql.internal.SparkyFastSessionStateInstaller
import org.apache.spark.sql.sparky.SparkSessionCompat
import com.bitsofbigdata.sparky.verify.VerifyEnv
import org.apache.spark.sql.SparkSession

/** Which settings a query runs with. */
sealed abstract class Mode(val name: String)

object Mode {
  /** Reference Spark session with Sparky rules disabled. */
  case object Stock extends Mode("stock")
  /** The session-settable part of the profile under test, with its rules switched on. */
  final case class UnderTest(profile: Profile) extends Mode(profile.name)

  /** The JVM's profile as a mode (`-Dsparky.profile`; not available in the stock JVM). */
  lazy val Profile: Mode = UnderTest(VerifyEnv.profile.getOrElse(
    throw new IllegalStateException("no profile under test in the stock JVM")))

  // Profile levels are cumulative. The highest requested level satisfies every
  // suite's minimum level that any of the requested profiles can satisfy.
  private[conformance] def stockOwner(requested: String): ProfileLevel =
    requested.split(",").iterator.map(_.trim).filter(_.nonEmpty)
      .map(ProfileLevel.fromName).maxBy(_.ordinal())

  lazy val owner: ProfileLevel =
    stockOwner(sys.props.getOrElse("sparky.verifyProfiles", VerifyEnv.profileName))

  def all: Seq[Mode] = {
    val reference = if (VerifyEnv.level.contains(owner)) Seq(Stock) else Seq.empty
    reference ++ VerifyEnv.profile.map(_ => Profile).toSeq
  }
}

/**
 * A session plus the settings that make up the profile's mode on it. Stock and profile differ
 * only in session settings, so one JVM (one SparkContext) runs both.
 */
trait CompatEnv {
  def spark: SparkSession
  def stats: JobStats

  /** Session settings of the profile under test. */
  def profileSettings: Map[String, String] = VerifyEnv.profile.map(_.sessionSettings).getOrElse(Map.empty)

  /** Runs `body` with `mode`'s settings on `session`; restores the session's own values afterwards. */
  def withMode[T](session: SparkSession, mode: Mode)(body: => T): T = {
    val keys = profileSettings.keySet + SparkyConf.InlineEnabled + SparkyConf.SingleStageEnabled + SparkyConf.FastRuleExecEnabled
    val saved = keys.iterator.map(k => k -> session.conf.getOption(k)).toMap
    val sc = session.sparkContext
    val savedInline = Option(sc.getLocalProperty(SparkyConf.InlineEnabled))
    val inline = mode match {
      case Mode.UnderTest(_) =>
        profileSettings.foreach { case (k, v) => session.conf.set(k, v) }
        profileSettings.get(SparkyConf.InlineEnabled).contains("true")
      case Mode.Stock =>
        session.conf.set(SparkyConf.SingleStageEnabled, "false")
        session.conf.set(SparkyConf.InlineEnabled, "false")
        session.conf.set(SparkyConf.FastRuleExecEnabled, "false")
        false
    }
    session.conf.set(SparkyConf.InlineEnabled, inline.toString)
    // RDD-level jobs outside SQL executions read the switch from the thread's local properties
    sc.setLocalProperty(SparkyConf.InlineEnabled, inline.toString)
    try body
    finally {
      sc.setLocalProperty(SparkyConf.InlineEnabled, savedInline.orNull)
      saved.foreach {
        case (k, Some(v)) => session.conf.set(k, v)
        case (k, None)    => session.conf.unset(k)
      }
    }
  }
}

object CompatEnv {
  val reference: String = sys.env.getOrElse("SPARKY_REFERENCE", "stock")

  /**
   * Starts the JVM's SparkContext as an [[InlineSparkContext]] with inline jobs off by default:
   * only the `patchedEngine` mode (`withMode`) turns them on, so stock mode runs on the real
   * DAGScheduler. The Sparky extensions come through ServiceLoader and stay off until `withMode`.
   */
  def startInlineContext(conf: Map[String, String]): Unit =
    if (org.apache.spark.sparky.SparkInternals.activeContext.isEmpty) {
      new InlineSparkContext(new org.apache.spark.SparkConf().setAll(conf + (SparkyConf.InlineEnabled -> "false")))
    }

  /** Builds a dual-mode session with Sparky extensions explicitly registered (inert in Stock mode). */
  def buildCompatSession(conf: Map[String, String]): SparkSession = {
    startInlineContext(conf)
    val b = SparkSession.builder()
    conf.foreach { case (k, v) => b.config(k, v) }
    // Set session defaults before profile overrides and any SQL file's explicit SET.
    reference match {
      case "stock" =>
      case "shuffle4" => b.config("spark.sql.shuffle.partitions", "4")
      case "shuffle4-delta4" =>
        b.config("spark.sql.shuffle.partitions", "4")
        b.config("spark.databricks.delta.snapshotPartitions", "4")
      case other => throw new IllegalArgumentException(s"Unknown SPARKY_REFERENCE: $other")
    }
    b.withExtensions(ext => new SparkyExtensions().apply(ext))
    b.withExtensions(ComponentSupport.registerAllAlwaysOnExtensions)
    val session = b.getOrCreate()
    SparkSessionCompat.asClassic(session).foreach(SparkyFastSessionStateInstaller.install)
    require(SparkyExtensions.isInstalled(session), "sparky-verify: SparkyExtensions must be installed on dual-mode session")
    session
  }
}

/**
 * The one session of the conformance JVM: `local[4]`, configurable reference settings. Stock and profile differ
 * only in session settings, so both run in this JVM and see the same tables:
 *
 *  - profile: `Profile.sessionSettings` (1 shuffle partition, no AQE, interpreted expressions,
 *    planning settings, the profile's rule switches);
 *  - stock: whatever the session has (SPARKY_REFERENCE defaults plus any explicit SET), rules off.
 *
 * The SparkContext-level part of the profile (local[1], boot settings) is not compared here; it
 * does not change plans or results.
 */
object CompatSession extends CompatEnv {

  lazy val spark: SparkSession = {
    val conf = Map(
      "spark.master"            -> "local[4]",
      "spark.app.name"          -> "sparky-conformance",
      "spark.ui.enabled"        -> "false",
      "spark.sql.warehouse.dir" -> Files.createTempDirectory("sparky-conformance-warehouse").toUri.toString
    )
    CompatEnv.buildCompatSession(conf)
  }

  lazy val stats: JobStats = JobStats.attach(spark.sparkContext)
}
