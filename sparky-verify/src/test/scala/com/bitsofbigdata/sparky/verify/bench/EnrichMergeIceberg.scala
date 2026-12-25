package com.bitsofbigdata.sparky.verify.bench

import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Iceberg equivalent of [[EnrichMerge]]:
 * input dataset -> join Iceberg `devices` -> join Iceberg `sites` -> MERGE into Iceberg `target`.
 * Every batch updates existing rows and inserts new ones. The expected table content is tracked
 * in plain Scala, so each engine profile is graded against ground truth.
 */
final class EnrichMergeIceberg(spark: SparkSession, base: String, preset: Preset) extends Scenario {
  import spark.implicits._

  private val devicesTable = "bench_devices"
  private val sitesTable   = "bench_sites"
  private val targetTable  = "bench_target"

  private def siteOf(device: Int): Int = device % preset.sites
  private def siteName(site: Int): String = s"site-$site"
  private def region(site: Int): String = s"region-${site % 2}"
  private def deviceType(device: Int): String = if (device % 2 == 0) "meter" else "sensor"
  private def deviceOf(reading: Long): Int = (reading % preset.devices).toInt

  private def enrich(id: Long, value: Double, version: Int): Enriched = {
    val d = deviceOf(id); val site = siteOf(d)
    Enriched(id, d, deviceType(d), siteName(site), region(site), value, version)
  }

  private var expected: Map[Long, Enriched] = Map.empty

  def setup(): Unit = {
    (0 until preset.sites).map(s => (s, siteName(s), region(s))).toDF("site_id", "site_name", "region")
      .writeTo(sitesTable).using("iceberg").create()
    (0 until preset.devices).map(d => (d, siteOf(d), deviceType(d))).toDF("device_id", "site_id", "device_type")
      .writeTo(devicesTable).using("iceberg").create()
    val initial = (0L until preset.target.toLong).map(id => enrich(id, id.toDouble, 0))
    initial.toDF().writeTo(targetTable).using("iceberg").create()
    expected = initial.map(r => r.reading_id -> r).toMap
  }

  def inputBatch(i: Int): Seq[(Long, Int, Double, Int)] = {
    val updates = (0 until preset.updatesPerBatch).map(k => (i.toLong * preset.updatesPerBatch + k) % preset.target)
    val inserts = (0 until preset.insertsPerBatch).map(k => preset.target.toLong + i.toLong * preset.input + k)
    (updates ++ inserts).map(id => (id, deviceOf(id), id * 0.5 + i, i + 1))
  }

  def runBatch(i: Int): Unit = {
    val batch = inputBatch(i)
    val input: DataFrame = batch.toDF("reading_id", "device_id", "value", "version")
    val devices = spark.table(devicesTable)
    val sites = spark.table(sitesTable)
    val enriched = input
      .join(devices, Seq("device_id"))
      .join(sites, Seq("site_id"))
      .select("reading_id", "device_id", "device_type", "site_name", "region", "value", "version")

    enriched.createOrReplaceTempView("bench_enriched_src")
    spark.sql(
      s"""MERGE INTO $targetTable t USING bench_enriched_src s ON t.reading_id = s.reading_id
         |WHEN MATCHED THEN UPDATE SET *
         |WHEN NOT MATCHED THEN INSERT *""".stripMargin)

    batch.foreach { case (id, _, value, version) => expected += id -> enrich(id, value, version) }
  }

  def checksums(): (String, String) = {
    val actual = spark.table(targetTable).as[Enriched].collect().map(_.line).toSeq
    (md5(actual), md5(expected.values.map(_.line).toSeq))
  }

  def expectedRows: Int = expected.size

  private def md5(lines: Seq[String]): String = Scenarios.md5(lines.sorted)
}
