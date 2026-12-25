package com.bitsofbigdata.sparky.verify.conformance.iceberg

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import com.bitsofbigdata.sparky.{JobStats, SparkConfGroups, SparkyComponents}
import com.bitsofbigdata.sparky.iceberg.IcebergConfGroups
import com.bitsofbigdata.sparky.verify.conformance.{CompatEnv, DualModeSuite}
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * `local[4]` session with Iceberg and Sparky's Iceberg extensions (inert until switched on).
 * Profile mode = the profile's session settings, including its [[IcebergConfGroups]] groups;
 * stock mode = Spark and Iceberg defaults.
 */
object IcebergCompatSession extends CompatEnv {

  lazy val spark: SparkSession = {
    val wh = Files.createTempDirectory("sparky-iceberg-warehouse").toUri.toString
    var conf = Map(
      "spark.master"                              -> "local[4]",
      "spark.app.name"                            -> "sparky-conformance-iceberg",
      "spark.ui.enabled"                          -> "false",
      "spark.sql.warehouse.dir"                   -> wh,
      "spark.sql.catalog.spark_catalog.warehouse" -> wh
    ) ++ SparkConfGroups.settings(Seq(IcebergConfGroups.wiring, IcebergConfGroups.sparkyExtensions))
    if (!sys.env.get("SPARKY_HADOOP_FS").contains("stock")) conf ++= SparkConfGroups.localFs.settings
    CompatEnv.buildCompatSession(conf)
  }

  lazy val stats: JobStats = JobStats.attach(spark.sparkContext)
}

/** Dual-mode suite on the Iceberg session, with per-test table names. */
trait IcebergDualModeSuite extends DualModeSuite {

  override protected def env: CompatEnv = IcebergCompatSession
  override protected def requiredComponents: Seq[SparkyComponents] = Seq(SparkyComponents.ICEBERG)

  private val counter = new AtomicInteger()

  protected def newTable(name: String): String = s"${name}_${mode.name}_${counter.incrementAndGet()}"

  protected def intStrings(df: DataFrame): Seq[(Int, String)] =
    df.collect().map(r => (r.getInt(0), r.getString(1))).toSeq.sorted

  protected def operations(table: String): Seq[String] =
    spark.sql(s"SELECT operation FROM default.$table.snapshots ORDER BY committed_at")
      .collect().map(_.getString(0)).toSeq

  protected def errorCondition(body: => Any): String = {
    val e = intercept[Throwable](body)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collectFirst {
      case t: SparkThrowable if org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(t) != null =>
        org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(t)
    }.getOrElse(fail(s"no error condition in $e", e))
  }
}
