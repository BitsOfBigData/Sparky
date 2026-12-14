package com.bitsofbigdata.sparky.iceberg

import java.nio.file.Files

import com.bitsofbigdata.sparky.{SparkConfGroups, SparkyComponents, SparkyProfiles}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

/** The semantics-preserving groups work on a plain Spark session and keep Iceberg's behaviour. */
class IcebergConfGroupsSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = {
    val wh = Files.createTempDirectory("sparky-iceberg-conf-wh").toAbsolutePath.toString
    val b = SparkSession.builder().master("local[1]").appName("iceberg-conf-groups-spec")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.catalog.spark_catalog.warehouse", wh)
    SparkConfGroups.settings(IcebergConfGroups.forLevel(patchedEngine = false)).foreach { case (k, v) => b.config(k, v) }
    b.getOrCreate()
  }

  test("MERGE updates and inserts, and commits real Iceberg snapshots") {
    val s = spark
    import s.implicits._
    Seq((1, "a"), (2, "b")).toDF("id", "v").writeTo("conf_merge_t").using("iceberg").create()
    Seq((2, "B"), (3, "c")).toDF("id", "v").createOrReplaceTempView("conf_merge_src")
    spark.sql(
      """MERGE INTO conf_merge_t t USING conf_merge_src s ON t.id = s.id
        |WHEN MATCHED THEN UPDATE SET *
        |WHEN NOT MATCHED THEN INSERT *""".stripMargin)

    val result = spark.table("conf_merge_t").as[(Int, String)].collect().sorted.toSeq
    assert(result == Seq((1, "a"), (2, "B"), (3, "c")))
    val ops = spark.sql("SELECT operation FROM default.conf_merge_t.snapshots ORDER BY committed_at").as[String].collect().toSeq
    assert(ops == Seq("append", "overwrite"))
  }

  test("profile values are applied to the session") {
    assert(spark.conf.get("spark.sql.iceberg.data-planning-mode") == "local")
    assert(spark.conf.get("spark.sql.iceberg.locality.enabled") == "false")
    assert(spark.conf.get("spark.sql.iceberg.distribution-mode") == "none")
  }

  test("ICEBERG adds the semantics-preserving groups to every profile, Iceberg internals only to patchedEngine") {
    val names = Seq("iceberg-wiring", "iceberg-planning", "iceberg-catalog", "iceberg-write")
    val patched = Seq("iceberg-sparky-extensions", "iceberg-driver-state", "iceberg-in-memory-dml", "iceberg-lean-writes")
    for (p <- Seq(SparkyProfiles.singleNodeConfig(SparkyComponents.ICEBERG), SparkyProfiles.planRewrites(SparkyComponents.ICEBERG))) {
      assert(names.forall(p.groupNames.contains), p)
      assert(!patched.exists(p.groupNames.contains), p)
      assert(p.settings("spark.sql.extensions") == IcebergConfGroups.IcebergExtension)
    }
    val p = SparkyProfiles.patchedEngine(SparkyComponents.ICEBERG)
    assert((names ++ patched).forall(p.groupNames.contains), p)
    assert(p.settings("spark.sql.extensions") == s"${IcebergConfGroups.IcebergExtension},${classOf[SparkyIcebergExtensions].getName}")
    assert(p.settings("spark.sparky.components") == "ICEBERG")
  }

  test("IcebergSupport.adjustOptions mirrors catalog settings onto named Iceberg catalogs without overriding user keys") {
    val support = new IcebergSupport
    val profileOpts = SparkyProfiles.patchedEngine(SparkyComponents.ICEBERG).settings
    val userOpts = Map(
      "spark.sql.warehouse.dir"                           -> "/tmp/wh",
      "spark.sql.catalog.local"                           -> IcebergConfGroups.IcebergCatalog,
      "spark.sql.catalog.local.type"                      -> "hadoop",
      "spark.sql.catalog.local.table-default.write.parquet.compression-codec" -> "snappy"
    )
    val adjusted = support.adjustOptions(profileOpts ++ userOpts)
    assert(adjusted("spark.sql.catalog.local.metrics-reporter-impl") == classOf[NoOpMetricsReporter].getName)
    assert(adjusted("spark.sql.catalog.local.io.manifest.cache-enabled") == "true")
    assert(adjusted("spark.sql.catalog.local.table-default.write.metadata.metrics.default") == "counts")
    assert(adjusted("spark.sql.catalog.local.warehouse") == "/tmp/wh")
    // Explicit user override is preserved
    assert(adjusted("spark.sql.catalog.local.table-default.write.parquet.compression-codec") == "snappy")
  }
}
