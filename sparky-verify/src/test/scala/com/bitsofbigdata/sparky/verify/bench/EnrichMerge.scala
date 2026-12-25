package com.bitsofbigdata.sparky.verify.bench

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Table sizes of one scenario run; unit tests typically use 1-100 rows, 1000 at most. */
final case class Preset(name: String, input: Int, devices: Int, sites: Int, target: Int) {
  val updatesPerBatch: Int = math.min(math.max(1, input / 2), target)
  val insertsPerBatch: Int = input - updatesPerBatch
}

object Preset {
  val xs = Preset("xs", input = 5, devices = 10, sites = 3, target = 10)
  val s  = Preset("s", input = 100, devices = 50, sites = 5, target = 100)
  val m  = Preset("m", input = 1000, devices = 200, sites = 20, target = 1000)
  val all: Seq[Preset] = Seq(xs, s, m)
  def byName(n: String): Preset = all.find(_.name == n).getOrElse(throw new IllegalArgumentException(s"unknown preset '$n'"))
}

/** One row of the merge target; also the ground-truth model. */
final case class Enriched(
    reading_id: Long, device_id: Int, device_type: String, site_name: String, region: String,
    value: Double, version: Int) {
  def line: String = productIterator.mkString("|")
}

/**
 * input dataset -> join delta `devices` -> join delta `sites` -> MERGE into delta `target`.
 * Every batch updates existing rows and inserts new ones. The expected table content is tracked
 * in plain Scala, so each engine profile is graded against ground truth.
 */
final class EnrichMerge(spark: SparkSession, base: String, preset: Preset) extends Scenario {
  import spark.implicits._

  val devicesPath = s"$base/devices"
  val sitesPath   = s"$base/sites"
  val targetPath  = s"$base/target"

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

  /** Creates the two dimension tables and the pre-filled target table. */
  def setup(): Unit = {
    (0 until preset.sites).map(s => (s, siteName(s), region(s))).toDF("site_id", "site_name", "region")
      .write.format("delta").save(sitesPath)
    (0 until preset.devices).map(d => (d, siteOf(d), deviceType(d))).toDF("device_id", "site_id", "device_type")
      .write.format("delta").save(devicesPath)
    val initial = (0L until preset.target.toLong).map(id => enrich(id, id.toDouble, 0))
    initial.toDF().write.format("delta").save(targetPath)
    expected = initial.map(r => r.reading_id -> r).toMap
  }

  /** The raw input batch `i` (what a test would build from a Seq). */
  def inputBatch(i: Int): Seq[(Long, Int, Double, Int)] = {
    val updates = (0 until preset.updatesPerBatch).map(k => ((i.toLong * preset.updatesPerBatch + k) % preset.target))
    val inserts = (0 until preset.insertsPerBatch).map(k => preset.target.toLong + i.toLong * preset.input + k)
    (updates ++ inserts).map(id => (id, deviceOf(id), id * 0.5 + i, i + 1))
  }

  def runBatch(i: Int): Unit = {
    val batch = inputBatch(i)
    val input: DataFrame = batch.toDF("reading_id", "device_id", "value", "version")
    val devices = spark.read.format("delta").load(devicesPath)
    val sites = spark.read.format("delta").load(sitesPath)
    val enriched = input
      .join(devices, Seq("device_id"))
      .join(sites, Seq("site_id"))
      .select("reading_id", "device_id", "device_type", "site_name", "region", "value", "version")

    DeltaTable.forPath(spark, targetPath).as("t")
      .merge(enriched.as("s"), "t.reading_id = s.reading_id")
      .whenMatched().updateAll()
      .whenNotMatched().insertAll()
      .execute()

    batch.foreach { case (id, _, value, version) => expected += id -> enrich(id, value, version) }
  }

  def checksums(): (String, String) = {
    val actual = spark.read.format("delta").load(targetPath).as[Enriched].collect().map(_.line).toSeq
    (md5(actual), md5(expected.values.map(_.line).toSeq))
  }

  def expectedRows: Int = expected.size

  private def md5(lines: Seq[String]): String = Scenarios.md5(lines.sorted)
}
