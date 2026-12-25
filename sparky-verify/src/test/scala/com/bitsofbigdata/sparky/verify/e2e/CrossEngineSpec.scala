package com.bitsofbigdata.sparky.verify.e2e

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import com.bitsofbigdata.sparky.verify.e2e.iot.{IotFixture, IotPaths, IotPipeline}
import com.bitsofbigdata.sparky.testkit.{DeltaTesting, SparkyTestSession}
import com.bitsofbigdata.sparky.testkit.DataFrameAssertions.assertRows
import com.bitsofbigdata.sparky.testkit.TestPaths.newPath
import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.sparky.InMemoryMergeCommand
import org.scalatest.funsuite.AnyFunSuite

/**
 * Tables written under the profile (on `patchedEngine`: inline jobs, driver-side state, in-memory
 * MERGE/UPDATE/DELETE) are ordinary Delta tables. A separate JVM with stock Spark + Delta validates every version's
 * checksum against its own state reconstruction, reads them with identical results, and
 * continues writing; nano then reads and writes on top of the stock commits.
 */
class CrossEngineSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = SparkyTestSession.getOrCreate()

  private def readDelta(path: String): DataFrame = DeltaTesting.readDelta(spark, path)

  private def activeProfile = { spark; SparkyTestSession.profile }

  private def fingerprint(path: String): String = TableFingerprint.of(readDelta(path))

  private def writeLanding(dir: String, lines: Seq[String]): String = {
    Files.createDirectories(Paths.get(dir))
    Files.write(Paths.get(dir, "part-00000.json"), lines.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))
    dir
  }

  test("tables written under the profile are valid Delta tables for stock Delta, and the other way round") {
    assume(activeProfile.exists(_.level != com.bitsofbigdata.sparky.ProfileLevel.STOCK),
      "profiles only (the stock JVM is started by the test)")
    import IotFixture._
    val paths = IotPaths(newPath("iot"))
    val landing = newPath("landing")
    val runsBefore = InMemoryMergeCommand.runs.get()

    IotPipeline.runMeters(spark, writeLanding(s"$landing/m1", metersBatch1.map(meterJson)), paths)
    IotPipeline.runReadings(spark, writeLanding(s"$landing/ra", readingsA.map(readingJson)), paths)
    IotPipeline.runDeviceStats(spark, paths)
    IotPipeline.runMeters(spark, writeLanding(s"$landing/m2", metersBatch2.map(meterJson)), paths)
    IotPipeline.runReadings(spark, writeLanding(s"$landing/rb", readingsB.map(readingJson)), paths)
    IotPipeline.runDeviceStats(spark, paths)
    IotPipeline.runAggregates(spark, paths, asOf, aggregateDays)

    // a partitioned table changed by nano's UPDATE and DELETE (data and partition-only conditions)
    val byDay = newPath("by-day")
    readDelta(paths.readings).selectExpr("device_id", "value", "to_date(ts) AS day").write.format("delta")
      .partitionBy("day").save(byDay)
    spark.sql(s"UPDATE delta.`$byDay` SET value = value * 2 WHERE device_id = 'dev-01'")
    spark.sql(s"DELETE FROM delta.`$byDay` WHERE value > 70")
    spark.sql(s"DELETE FROM delta.`$byDay` WHERE day = DATE'${asOf.minusDays(4)}'")
    if (activeProfile.exists(_.level.includes(com.bitsofbigdata.sparky.ProfileLevel.PATCHED_ENGINE)))
      assert(InMemoryMergeCommand.runs.get() - runsBefore >= 7, "patchedEngine's in-memory DML must have written these tables")

    val tables = Seq(paths.devices, paths.readings, paths.deviceStats, paths.aggregates, byDay)
    val stockFingerprints = StockDeltaCheck.runInStockJvm("verify" +: tables: _*)
    tables.foreach(t => assert(stockFingerprints(t) == fingerprint(t), s"stock Delta reads $t differently"))

    // stock continues the devices table (MERGE + append, commit verification on); nano reads and writes on top
    val afterStock = StockDeltaCheck.runInStockJvm("write", paths.devices)(paths.devices)
    DeltaLog.clearCache()
    assert(fingerprint(paths.devices) == afterStock, "nano reads the stock-written versions differently")
    val s = spark
    import s.implicits._
    DeltaTable.forPath(spark, paths.devices).as("t")
      .merge(Seq(("dev-stock", "site-nano", true)).toDF("device_id", "site", "active").as("s"), "t.device_id = s.device_id")
      .whenMatched().updateAll().execute()
    assertRows(readDelta(paths.devices).where("device_id LIKE 'dev-stock%' OR device_id = 'dev-01'"))(
      Row("dev-01", "site-stock", true), Row("dev-stock", "site-nano", true), Row("dev-stock-2", "site-s", true))
    assert(StockDeltaCheck.runInStockJvm("verify", paths.devices)(paths.devices) == fingerprint(paths.devices))
  }
}
