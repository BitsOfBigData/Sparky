package com.bitsofbigdata.sparky.verify.e2e.iot

import java.time.{Instant, LocalDate, ZoneOffset}

/**
 * Deterministic input of the IoT pipeline and its expected results, computed in plain Scala.
 * 10 devices x 96 hourly readings = 960 readings (unit-test scale: at most 1000 rows).
 *
 * Order of events: meters batch 1, readings batch A (hours 0-47), meters batch 2 (devices 0-2 move
 * to new sites), readings batch B (hours 48-95). Readings are joined with the devices table as it
 * is when they arrive, so batch A carries the old sites and batch B the new ones.
 */
object IotFixture {

  val devices = 10
  val hours = 96
  val moved = 3
  val asOf: LocalDate = LocalDate.of(2026, 10, 13)
  val aggregateDays = 2
  private val start: Instant = asOf.minusDays(4).atStartOfDay(ZoneOffset.UTC).toInstant

  final case class Meter(deviceId: String, site: String, active: Boolean, seq: Long)
  final case class Reading(deviceId: String, value: Double, tsMillis: Long, hour: Int)

  private def dev(i: Int) = f"dev-$i%02d"
  private def initialSite(i: Int) = s"site-${i % 3}"
  private def movedSite(i: Int) = s"site-new-$i"

  /** First registration of all devices; dev-00 is registered twice, the later `seq` wins. */
  val metersBatch1: Seq[Meter] =
    (0 until devices).map(i => Meter(dev(i), if (i == 0) "site-tmp" else initialSite(i), active = true, seq = 1)) :+
      Meter(dev(0), initialSite(0), active = true, seq = 2)

  val metersBatch2: Seq[Meter] = (0 until moved).map(i => Meter(dev(i), movedSite(i), active = true, seq = 3))

  val readings: Seq[Reading] = for {
    d <- 0 until devices
    h <- 0 until hours
  } yield Reading(dev(d), (d % 7) * 10 + (h % 24) + 0.5, start.toEpochMilli + h * 3600000L, h)

  val readingsA: Seq[Reading] = readings.filter(_.hour < hours / 2)
  val readingsB: Seq[Reading] = readings.filter(_.hour >= hours / 2)

  def meterJson(m: Meter): String =
    s"""{"device_id":"${m.deviceId}","site":"${m.site}","active":${m.active},"seq":${m.seq}}"""

  def readingJson(r: Reading): String =
    s"""{"device_id":"${r.deviceId}","value":${r.value},"ts":${r.tsMillis}}"""

  // ---- expected results

  val expectedSites: Map[String, String] =
    (0 until devices).map(i => dev(i) -> (if (i < moved) movedSite(i) else initialSite(i))).toMap

  /** Site a reading was enriched with: the devices table at the time its batch arrived. */
  private def siteOf(r: Reading): String = {
    val i = r.deviceId.stripPrefix("dev-").toInt
    if (r.hour >= hours / 2 && i < moved) movedSite(i) else initialSite(i)
  }

  val expectedReadingsPerSite: Map[String, Long] =
    readings.groupBy(siteOf).map { case (s, rs) => s -> rs.size.toLong }

  /** (device, site, day) -> (avg value rounded to 6 places, count), days in [asOf - 2, asOf). */
  val expectedAggregates: Map[(String, String, LocalDate), (Double, Long)] =
    readings
      .map(r => (r, LocalDate.ofInstant(Instant.ofEpochMilli(r.tsMillis), ZoneOffset.UTC)))
      .filter { case (_, day) => !day.isBefore(asOf.minusDays(aggregateDays)) && day.isBefore(asOf) }
      .groupBy { case (r, day) => (r.deviceId, siteOf(r), day) }
      .map { case (k, rs) =>
        val vs = rs.map(_._1.value)
        k -> (BigDecimal(vs.sum / vs.size).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble, vs.size.toLong)
      }

  /** device -> (count, total, last reading time) over `rs`. */
  def expectedStats(rs: Seq[Reading]): Map[String, (Long, Double, Long)] =
    rs.groupBy(_.deviceId).map { case (d, xs) => d -> (xs.size.toLong, xs.map(_.value).sum, xs.map(_.tsMillis).max) }
}
