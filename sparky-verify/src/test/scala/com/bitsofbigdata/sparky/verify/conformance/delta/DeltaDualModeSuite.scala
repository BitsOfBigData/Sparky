package com.bitsofbigdata.sparky.verify.conformance.delta

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import com.bitsofbigdata.sparky.{JobStats, SparkConfGroups, SparkyComponents}
import com.bitsofbigdata.sparky.verify.conformance.{CompatEnv, DualModeSuite}
import com.bitsofbigdata.sparky.delta.DeltaConfGroups
import io.delta.tables.DeltaTable
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog

/**
 * `local[4]` session with Delta and Sparky's Delta extensions (inert until switched on). Profile
 * mode = the profile's session settings, including its [[DeltaConfGroups]] groups; stock mode =
 * Spark and Delta defaults with any partition overrides from SPARKY_REFERENCE.
 *
 * The static `local-fs` group (fork-free local file system) applies to the whole JVM, i.e. to both
 * modes, so the whole Delta/streaming corpus runs on it; `SPARKY_HADOOP_FS=stock` turns it off
 * (for stock budget numbers).
 */
object DeltaCompatSession extends CompatEnv {

  lazy val spark: SparkSession = {
    DeltaConfGroups.assertNoTestingFlags()
    var conf = Map(
      "spark.master"            -> "local[4]",
      "spark.app.name"          -> "sparky-conformance-delta",
      "spark.ui.enabled"        -> "false",
      "spark.sql.warehouse.dir" -> Files.createTempDirectory("sparky-delta-warehouse").toUri.toString
    ) ++ SparkConfGroups.settings(Seq(DeltaConfGroups.wiring, DeltaConfGroups.sparkyExtensions))
    if (!sys.env.get("SPARKY_HADOOP_FS").contains("stock")) conf ++= SparkConfGroups.localFs.settings
    CompatEnv.buildCompatSession(conf)
  }

  lazy val stats: JobStats = JobStats.attach(spark.sparkContext)
}

/** Dual-mode suite on the Delta session, with per-test table locations and names. */
trait DeltaDualModeSuite extends DualModeSuite {

  override protected def env: CompatEnv = DeltaCompatSession
  override protected def requiredComponents: Seq[SparkyComponents] = Seq(SparkyComponents.DELTA_LAKE)

  private val counter = new AtomicInteger()

  /** A fresh table location (never reused, so Delta's log cache cannot leak state between tests). */
  protected def newPath(name: String = "t"): String =
    workDir.resolve(s"$name-${mode.name}-${counter.incrementAndGet()}").toString

  /** A fresh catalog table name. */
  protected def newTable(name: String): String = s"${name}_${mode.name}_${counter.incrementAndGet()}"

  protected def delta(path: String): DataFrame = spark.read.format("delta").load(path)
  protected def table(path: String): DeltaTable = DeltaTable.forPath(spark, path)
  protected def deltaLog(path: String): DeltaLog = DeltaLog.forTable(spark, path)

  /** Rows of (Int, String) tables, sorted. */
  protected def intStrings(df: DataFrame): Seq[(Int, String)] =
    df.collect().map(r => (r.getInt(0), r.getString(1))).toSeq.sorted

  /** Operation names of the table history, oldest first. */
  protected def operations(path: String): Seq[String] =
    table(path).history().orderBy("version").select("operation").collect().map(_.getString(0)).toSeq

  /** operationMetrics of the latest commit. */
  protected def lastMetrics(path: String): Map[String, String] =
    table(path).history(1).select("operationMetrics").collect().head.getMap[String, String](0).toMap

  /** The error condition (error class) of `body`'s exception, also when wrapped. */
  protected def errorCondition(body: => Any): String = {
    val e = intercept[Throwable](body)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collectFirst {
      case t: SparkThrowable if org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(t) != null =>
        org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(t)
    }.getOrElse(fail(s"no error condition in $e", e))
  }
}
