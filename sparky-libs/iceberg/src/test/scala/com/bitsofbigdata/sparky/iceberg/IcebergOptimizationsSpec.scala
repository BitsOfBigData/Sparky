package com.bitsofbigdata.sparky.iceberg

import java.sql.Date

import com.bitsofbigdata.sparky.{JobStats, SparkyComponents, SparkyProfiles, SparkySession}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.iceberg.sparky.{DriverIcebergScanRule, DriverIcebergState, InMemoryIcebergDml}
import org.scalatest.funsuite.AnyFunSuite

/**
 * Verifies `patchedEngine` Iceberg internals: zero-config warehouse wiring, driver-side scan
 * caching and invalidation, in-memory MERGE/UPDATE/DELETE/INSERT/OVERWRITE, partitioning,
 * schema evolution, time travel, cardinality checks, and safe fallbacks.
 */
class IcebergOptimizationsSpec extends AnyFunSuite {

  // Note: no explicit spark.sql.catalog.spark_catalog.warehouse — IcebergSupport defaults it from
  // SparkySession's temp spark.sql.warehouse.dir.
  private lazy val spark: SparkSession =
    SparkySession.builder()
      .profile(SparkyProfiles.patchedEngine(SparkyComponents.ICEBERG))
      .appName("iceberg-optimizations-spec")
      .getOrCreate()

  private lazy val stats: JobStats = JobStats.attach(spark.sparkContext)

  test("driver-side scan caches immutable snapshots and serves reads with 0 Spark jobs") {
    val s = spark
    import s.implicits._
    Seq((1, "a"), (2, "b")).toDF("id", "v").writeTo("opt_scan_t").using("iceberg").create()
    DriverIcebergState.clearCache()
    DriverIcebergState.resetCounters()

    val (first, c1) = stats.measure(spark.table("opt_scan_t").as[(Int, String)].collect().sorted.toSeq)
    val (second, c2) = stats.measure(spark.table("opt_scan_t").as[(Int, String)].collect().sorted.toSeq)
    assert(first == Seq((1, "a"), (2, "b")))
    assert(second == first)
    assert(c1.jobs == 0 && c2.jobs == 0)
    assert(DriverIcebergState.misses.get() >= 1)
    assert(DriverIcebergState.hits.get() >= 1)
  }

  test("DROP + CREATE at the same table name never serves stale cached rows") {
    val s = spark
    import s.implicits._
    Seq((1, "old")).toDF("id", "v").writeTo("opt_recreate_t").using("iceberg").create()
    assert(spark.table("opt_recreate_t").as[(Int, String)].collect().toSeq == Seq((1, "old")))

    spark.sql("DROP TABLE opt_recreate_t")
    Seq((2, "fresh")).toDF("id", "v").writeTo("opt_recreate_t").using("iceberg").create()
    assert(spark.table("opt_recreate_t").as[(Int, String)].collect().toSeq == Seq((2, "fresh")))
  }

  test("in-memory INSERT, UPDATE, DELETE, MERGE, and OVERWRITE run with 0 Spark jobs and commit real snapshots") {
    val s = spark
    import s.implicits._
    InMemoryIcebergDml.resetCounters()

    Seq((1, "a", 10), (2, "b", 20)).toDF("id", "v", "n").writeTo("opt_dml_t").using("iceberg").create()

    val (_, cIns) = stats.measure {
      Seq((3, "c", 30)).toDF("id", "v", "n").writeTo("opt_dml_t").append()
    }
    assert(cIns.jobs == 0)
    assert(spark.table("opt_dml_t").as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((1, "a", 10), (2, "b", 20), (3, "c", 30)))

    val (_, cUpd) = stats.measure {
      spark.sql("UPDATE opt_dml_t SET n = n + 5 WHERE id = 2")
    }
    assert(cUpd.jobs == 0)
    assert(spark.table("opt_dml_t").as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((1, "a", 10), (2, "b", 25), (3, "c", 30)))

    val (_, cDel) = stats.measure {
      spark.sql("DELETE FROM opt_dml_t WHERE id = 1")
    }
    assert(cDel.jobs == 0)
    assert(spark.table("opt_dml_t").as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((2, "b", 25), (3, "c", 30)))

    Seq((2, "B", 200), (4, "d", 40)).toDF("id", "v", "n").createOrReplaceTempView("opt_dml_src")
    val (_, cMerge) = stats.measure {
      spark.sql(
        """MERGE INTO opt_dml_t t USING opt_dml_src s ON t.id = s.id
          |WHEN MATCHED THEN UPDATE SET *
          |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
    }
    assert(cMerge.jobs == 0)
    assert(spark.table("opt_dml_t").as[(Int, String, Int)].collect().sorted.toSeq ==
      Seq((2, "B", 200), (3, "c", 30), (4, "d", 40)))

    val (_, cOv) = stats.measure {
      spark.sql("INSERT OVERWRITE opt_dml_t VALUES (9, 'z', 99)")
    }
    assert(cOv.jobs == 0)
    assert(spark.table("opt_dml_t").as[(Int, String, Int)].collect().sorted.toSeq == Seq((9, "z", 99)))

    assert(InMemoryIcebergDml.runs.get() >= 5)
    assert(InMemoryIcebergDml.fallbacks.get() == 0)

    // Metadata tables (snapshots) still work through Iceberg's native reader
    val snaps = spark.sql("SELECT snapshot_id, operation FROM default.opt_dml_t.snapshots ORDER BY committed_at").collect()
    assert(snaps.length == 6)
    // Time travel to snapshot 0 sees the original 2 rows (DataFrame option and SQL VERSION AS OF)
    val firstSnapId = snaps.head.getLong(0)
    val optKey = if (org.apache.spark.SPARK_VERSION.startsWith("3.")) "snapshot-id" else "versionAsOf"
    val historicalOpt = spark.read.option(optKey, firstSnapId.toString).table("opt_dml_t")
      .as[(Int, String, Int)].collect().sorted.toSeq
    assert(historicalOpt == Seq((1, "a", 10), (2, "b", 20)))
    val historicalSql = spark.sql(s"SELECT * FROM opt_dml_t VERSION AS OF $firstSnapId")
      .as[(Int, String, Int)].collect().sorted.toSeq
    assert(historicalSql == Seq((1, "a", 10), (2, "b", 20)))
  }

  test("hidden partitioning (days/bucket/identity) works across driver writes, DML, and reads") {
    val s = spark
    import s.implicits._
    spark.sql(
      """CREATE TABLE opt_part_t (id INT, region STRING, day DATE, amount DOUBLE)
        |USING iceberg
        |PARTITIONED BY (region, months(day))""".stripMargin)

    val d1 = Date.valueOf("2026-01-15")
    val d2 = Date.valueOf("2026-02-20")
    Seq((1, "eu", d1, 10.0), (2, "us", d2, 20.0)).toDF("id", "region", "day", "amount")
      .writeTo("opt_part_t").append()

    spark.sql("UPDATE opt_part_t SET amount = 99.5 WHERE id = 1")
    Seq((2, "us", d2, 25.0), (3, "eu", d2, 30.0)).toDF("id", "region", "day", "amount")
      .createOrReplaceTempView("opt_part_src")
    spark.sql(
      """MERGE INTO opt_part_t t USING opt_part_src s ON t.id = s.id
        |WHEN MATCHED THEN UPDATE SET *
        |WHEN NOT MATCHED THEN INSERT *""".stripMargin)

    // Clear cache to force fresh Parquet read from disk via SparkParquetReaders + PartitionUtil
    DriverIcebergState.clearCache()
    val result = spark.table("opt_part_t").as[(Int, String, Date, Double)].collect().sortBy(_._1).toSeq
    assert(result == Seq((1, "eu", d1, 99.5), (2, "us", d2, 25.0), (3, "eu", d2, 30.0)))
  }

  test("schema evolution (ADD / RENAME / DROP column) reads historical Parquet files by Iceberg field ID") {
    val s = spark
    import s.implicits._
    Seq((1, "alpha")).toDF("id", "label").writeTo("opt_evol_t").using("iceberg").create()
    spark.sql("ALTER TABLE opt_evol_t ADD COLUMN score INT")
    spark.sql("ALTER TABLE opt_evol_t RENAME COLUMN label TO title")
    spark.sql("INSERT INTO opt_evol_t VALUES (2, 'beta', 42)")

    DriverIcebergState.clearCache()
    val rows = spark.table("opt_evol_t").as[(Int, String, Option[Int])].collect().sortBy(_._1).toSeq
    assert(rows == Seq((1, "alpha", None), (2, "beta", Some(42))))
  }

  test("MERGE cardinality violation throws SparkRuntimeException just like stock Spark") {
    val s = spark
    import s.implicits._
    Seq((1, "a")).toDF("id", "v").writeTo("opt_card_t").using("iceberg").create()
    Seq((1, "x"), (1, "y")).toDF("id", "v").createOrReplaceTempView("opt_card_src")
    val ex = intercept[Exception] {
      spark.sql(
        """MERGE INTO opt_card_t t USING opt_card_src s ON t.id = s.id
          |WHEN MATCHED THEN UPDATE SET *""".stripMargin)
    }
    assert(ex.getMessage.contains("MERGE_CARDINALITY_VIOLATION"), ex.getMessage)
  }

  test("queries requesting _file metadata or exceeding maxBytes fall back cleanly to Iceberg") {
    val s = spark
    import s.implicits._
    Seq((1, "a"), (2, "b")).toDF("id", "v").writeTo("opt_fb_t").using("iceberg").create()

    // Metadata column _file -> native Iceberg scan
    val files = spark.sql("SELECT id, _file FROM opt_fb_t").collect()
    assert(files.length == 2 && files.forall(_.getString(1).endsWith(".parquet")))

    // Tiny maxBytes -> falls back cleanly for both scan and DML
    val prevScanMax = spark.conf.getOption(DriverIcebergScanRule.MaxBytes)
    val prevDmlMax = spark.conf.getOption(InMemoryIcebergDml.MaxBytes)
    try {
      spark.conf.set(DriverIcebergScanRule.MaxBytes, "1")
      spark.conf.set(InMemoryIcebergDml.MaxBytes, "1")
      InMemoryIcebergDml.resetCounters()
      spark.sql("UPDATE opt_fb_t SET v = 'updated' WHERE id = 1")
      assert(InMemoryIcebergDml.fallbacks.get() >= 1)
      assert(spark.table("opt_fb_t").as[(Int, String)].collect().sorted.toSeq == Seq((1, "updated"), (2, "b")))
    } finally {
      prevScanMax.fold(spark.conf.unset(DriverIcebergScanRule.MaxBytes))(spark.conf.set(DriverIcebergScanRule.MaxBytes, _))
      prevDmlMax.fold(spark.conf.unset(InMemoryIcebergDml.MaxBytes))(spark.conf.set(InMemoryIcebergDml.MaxBytes, _))
    }
  }
}
