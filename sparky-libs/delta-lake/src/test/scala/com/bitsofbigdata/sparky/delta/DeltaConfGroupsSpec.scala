package com.bitsofbigdata.sparky.delta

import java.nio.file.{Files, Paths}

import com.bitsofbigdata.sparky.{SparkConfGroups, SparkyComponents, SparkyProfiles}
import io.delta.tables.DeltaTable
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

/** The semantics-preserving groups work on a plain Spark session and keep Delta's behaviour. */
class DeltaConfGroupsSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = {
    DeltaConfGroups.assertNoTestingFlags()
    val b = SparkSession.builder().master("local[1]").appName("delta-conf-groups-spec")
      .config("spark.ui.enabled", "false")
    SparkConfGroups.settings(DeltaConfGroups.forLevel(patchedEngine = false)).foreach { case (k, v) => b.config(k, v) }
    b.getOrCreate()
  }

  test("MERGE updates and inserts, and the commit keeps checksum files") {
    val s = spark
    import s.implicits._
    val path = Files.createTempDirectory("sparky-delta-merge").resolve("t").toString
    Seq((1, "a"), (2, "b")).toDF("id", "v").write.format("delta").save(path)
    DeltaTable.forPath(spark, path).as("t")
      .merge(Seq((2, "B"), (3, "c")).toDF("id", "v").as("s"), "t.id = s.id")
      .whenMatched().updateAll()
      .whenNotMatched().insertAll()
      .execute()

    val result = spark.read.format("delta").load(path).as[(Int, String)].collect().sorted.toSeq
    assert(result == Seq((1, "a"), (2, "B"), (3, "c")))
    val history = DeltaTable.forPath(spark, path).history().select("operation").as[String].collect().toSeq
    assert(history == Seq("MERGE", "WRITE"))
    assert(Files.exists(Paths.get(path, "_delta_log", "00000000000000000001.crc")), "incremental checksum kept")
  }

  test("profile values are applied to the session") {
    assert(spark.conf.get("spark.databricks.delta.snapshotPartitions") == "1")
    assert(spark.conf.get("spark.databricks.delta.allFilesInCrc.verificationMode.forceOnNonUTC.enabled") == "false")
  }

  test("DELTA_LAKE adds the semantics-preserving groups to every profile, Delta internals only to patchedEngine") {
    val names = Seq("delta-wiring", "delta-verification", "delta-state", "delta-table-cache", "delta-write")
    val patched = Seq("delta-sparky-extensions", "delta-driver-state", "delta-driver-txn", "delta-in-memory-dml", "delta-lean-writes")
    for (p <- Seq(SparkyProfiles.singleNodeConfig(SparkyComponents.DELTA_LAKE), SparkyProfiles.planRewrites(SparkyComponents.DELTA_LAKE))) {
      assert(names.forall(p.groupNames.contains), p)
      assert(!patched.exists(p.groupNames.contains), p)
      assert(p.settings("spark.sql.extensions") == DeltaConfGroups.DeltaExtension)
    }
    val p = SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE)
    assert((names ++ patched).forall(p.groupNames.contains), p)
    assert(p.settings("spark.sql.extensions") == s"${DeltaConfGroups.DeltaExtension},${classOf[SparkyDeltaExtensions].getName}")
    assert(p.settings("spark.sparky.components") == "DELTA_LAKE")
  }
}
