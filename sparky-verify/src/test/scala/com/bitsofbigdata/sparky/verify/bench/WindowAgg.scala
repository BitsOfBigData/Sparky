package com.bitsofbigdata.sparky.verify.bench

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object WindowAgg {
  /** Readings per batch: the preset's table size (10 / 100 / 1000). */
  def readings(p: Preset): Int = p.target
}

/**
 * Pure Spark, no Delta and no files: what a unit test of a transformation typically looks like.
 *
 * {{{
 *   readings (Seq.toDF) -> inner join devices (Seq.toDF)
 *     -> window per device ordered by ts: row_number, running sum, value - lag(value)
 *     -> groupBy(site_id, device_type): count, sum, max(running), sum of first values, avg(step)
 *     -> orderBy -> collect
 * }}}
 *
 * Both inputs are built from Scala collections in every batch, the way tests build fixtures.
 * Some readings reference unknown devices, so the inner join drops rows. All values are small
 * integers, so sums and averages are exact and the ground truth below can be compared as strings.
 */
final class WindowAgg(spark: SparkSession, preset: Preset) extends Scenario {
  import spark.implicits._

  private val nReadings = WindowAgg.readings(preset)
  private val knownDevices = preset.devices
  private var actualLines = Vector.empty[String]
  private var expectedLines = Vector.empty[String]

  private def siteOf(d: Int): Int = d % preset.sites
  private def deviceType(d: Int): String = if (d % 2 == 0) "meter" else "sensor"

  /** (reading_id, device_id, ts, value); about 1 in 12 readings has an unknown device. */
  def readingsBatch(i: Int): Seq[(Long, Int, Long, Long)] =
    (0 until nReadings).map { k =>
      val device = (k * 7 + i) % (knownDevices + knownDevices / 10 + 1)
      (k.toLong, device, (k * 31 + i * 17) % 10007L, (k * 13L + i * 5L) % 101L)
    }

  def devicesBatch: Seq[(Int, Int, String)] = (0 until knownDevices).map(d => (d, siteOf(d), deviceType(d)))

  def setup(): Unit = ()

  def runBatch(i: Int): Unit = {
    val readings = readingsBatch(i)
    val readingsDf = readings.toDF("reading_id", "device_id", "ts", "value")
    val devicesDf = devicesBatch.toDF("device_id", "site_id", "device_type")

    val w = Window.partitionBy("device_id").orderBy("ts", "reading_id")
    val result = readingsDf.join(devicesDf, Seq("device_id"))
      .withColumn("rn", row_number().over(w))
      .withColumn("running", sum("value").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
      .withColumn("step", col("value") - lag("value", 1, 0L).over(w))
      .groupBy("site_id", "device_type")
      .agg(
        count(lit(1)).as("n"),
        sum("value").as("total"),
        max("running").as("max_running"),
        sum(when(col("rn") === 1, col("value"))).as("firsts"),
        avg("step").as("avg_step"))
      .orderBy("site_id", "device_type")

    actualLines ++= result.collect().map(_.toSeq.mkString("|"))
    expectedLines ++= groundTruth(readings)
  }

  private def groundTruth(readings: Seq[(Long, Int, Long, Long)]): Seq[String] = {
    val joined = readings.filter(_._2 < knownDevices)
    // per device, ordered by (ts, reading_id): running sums, firsts, steps
    val perDevice = joined.groupBy(_._2).map { case (d, rs) =>
      val ordered = rs.sortBy(r => (r._3, r._1)).map(_._4)
      val running = ordered.scanLeft(0L)(_ + _).tail
      val steps = ordered.zip(0L +: ordered.init).map { case (v, prev) => v - prev }
      d -> (ordered, running, steps)
    }
    perDevice.groupBy { case (d, _) => (siteOf(d), deviceType(d)) }.toSeq.sortBy(_._1).map {
      case ((site, dtype), devices) =>
        val all = devices.values.toSeq
        val n = all.map(_._1.size).sum
        val total = all.map(_._1.sum).sum
        val maxRunning = all.map(_._2.max).max
        val firsts = all.map(_._1.head).sum
        val avgStep = all.map(_._3.sum).sum.toDouble / n
        s"$site|$dtype|$n|$total|$maxRunning|$firsts|$avgStep"
    }
  }

  def checksums(): (String, String) = (Scenarios.md5(actualLines), Scenarios.md5(expectedLines))

  def expectedRows: Int = expectedLines.size
}
