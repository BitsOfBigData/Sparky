package com.bitsofbigdata.sparky.iothub

import java.time.Instant

import org.apache.spark.sql.Row
import org.scalatest.funsuite.AnyFunSuite

/** Shared scenarios exercise the complete stream through either package's own fixture. */
trait HubCases extends AnyFunSuite {
  protected def newHub(): HubFixture
  protected def at(minutes: Int): Instant
}

trait PayloadCases extends HubCases {
  private val device = """"meterNumber":"A","deviceId":"D","updatedAt":"2026-01-01T00:00:00Z""""
  private val reading = """"meterNumber":"A","readingTimestamp":"2026-01-01T00:00:00Z""""

  // The good neighbor must survive in the very same micro-batch as the bad record.
  private def malformed(source: String, description: String, payload: String, reason: String): Unit =
    test(s"$source quarantine preserves the original payload and source for $description") {
      val h = newHub()
      val topic = if (source == "devices") {
        h.sendDevice("A", payload, at(2))
        h.config.devicesTopic
      } else {
        h.sendReading("A", payload, at(2))
        h.config.readingsTopic
      }
      h.meter("B")
      h.reading("B", at(3), 9)
      val report = h.runBatch()
      assert(report.rejected == 1 && report.published == 1, report)
      val errors = h.rejected.collect()
      assert(errors.length == 1)
      val row = errors.head
      assert(row.getAs[String]("topic") == topic && row.getAs[String]("payload") == payload)
      assert(row.getAs[String]("reason").startsWith(reason), row)
      assert(row.getAs[Long]("batchId") == report.batchId)
      assert(row.getAs[java.sql.Timestamp]("ingressTimestamp").toInstant == at(2))
      assert(h.lastReading("B") == ((at(3), 9.0, 1)))
    }

  for (source <- Seq("devices", "readings")) {
    malformed(source, "truncated JSON", """{"meterNumber":""", "invalid JSON")
    malformed(source, "an array envelope", """[{"meterNumber":"A"}]""", "payload is not a JSON object")
    malformed(source, "a null meter number", """{"meterNumber":null}""", "missing field 'meterNumber'")
    malformed(source, "an empty meter number", """{"meterNumber":""}""", "missing field 'meterNumber'")
  }
  malformed("devices", "missing device ID", """{"meterNumber":"A"}""", "missing field 'deviceId'")
  malformed("devices", "empty device ID", """{"meterNumber":"A","deviceId":""}""", "missing field 'deviceId'")
  malformed("devices", "a reading sent to the device topic", s"{$reading}", "missing field 'deviceId'")
  malformed("devices", "missing update time", """{"meterNumber":"A","deviceId":"D"}""", "missing field 'updatedAt'")
  malformed("devices", "a date without a time", """{"meterNumber":"A","deviceId":"D","updatedAt":"2026-01-01"}""",
    "field 'updatedAt' is not an ISO-8601 instant")
  malformed("readings", "a device sent to the readings topic", s"{$device}", "missing field 'readingTimestamp'")
  malformed("readings", "a local timestamp without an offset", """{"meterNumber":"A","readingTimestamp":"2026-01-01T01:00:00"}""",
    "field 'readingTimestamp' is not an ISO-8601 instant")
  for ((kind, value) <- Seq("quoted number" -> "\"12\"", "boolean" -> "true", "nested measure" -> """{"amount":3}"""))
    malformed("readings", kind, s"""{$reading,"value":$value}""", "field 'value' is not a number")

  for ((raw, rounded) <- Seq(
    "0.00049" -> 0.0, "0.0005" -> 0.001, "-0.00049" -> 0.0, "-0.0" -> 0.0,
    "1.2344" -> 1.234, "1.2345" -> 1.235, "9.9995" -> 10.0, "1.25e3" -> 1250.0,
    "5E-4" -> 0.001, "1e-12" -> 0.0, "2147483648" -> 2147483648.0, "999999.9999" -> 1000000.0
  )) test(s"normalize JSON number $raw to $rounded before validation, persistence and delivery") {
    val h = newHub()
    h.meter("A")
    h.sendReading("A", s"""{$reading,"value":$raw}""")
    val report = h.runBatch()
    assert(report.published == 1 && report.rejected == 0, report)
    assert(h.readings.select("value", "unit").collect().toSeq == Seq(Row(rounded, null)))
    val messages = h.published
    assert(messages.size == 1)
    val version = messages.head.get("currentVersion")
    assert(version.get("value").asDouble() == rounded && version.get("unit").isNull)
  }

  for {
    known <- Seq(true, false)
    future <- Seq(true, false)
    value <- Seq("1", "null", "-0.0005")
    if !known || future || value != "1"
  } test(s"report every failed rule in order (registered=$known, future=$future, value=$value)") {
    val h = newHub()
    if (known) h.meter("A")
    val timestamp = if (future) at(1440) else at(1)
    h.sendReading("A", s"""{"meterNumber":"A","readingTimestamp":"$timestamp","value":$value}""")
    val reasons = Seq(
      Option.when(!known)("unknown meter"),
      Option.when(value == "null")("value is required"),
      Option.when(value == "-0.0005")("value must not be less than 0.0"),
      Option.when(future)("readingTimestamp must not be in the future")
    ).flatten
    val report = h.runBatch()
    assert(report.readings == 1 && report.rejected == 1 && report.published == 0, report)
    assert(h.rejected.select("reason").collect().toSeq == Seq(Row(reasons.mkString("; "))))
    assert(h.lastReadings.isEmpty && h.readings.isEmpty)
  }

  for {
    location <- Seq(None, Some("Łódź"))
    kind <- Seq(None, Some("water"))
    active <- Seq(None, Some(false))
  } test(s"preserve partial meter metadata in Delta and enrichment ($location, $kind, $active)") {
    val h = newHub()
    val fields = Seq(location.map(v => s""""location":"$v""""), kind.map(v => s""""meterType":"$v""""),
      active.map(v => s""""active":$v""")).flatten
    h.sendDevice("A", (device +: fields).mkString("{", ",", "}"))
    h.reading("A", at(1), 2)
    h.runBatch()
    val town = location.getOrElse("")
    val meterType = kind.getOrElse("unknown")
    assert(h.meters.select("location", "meterType", "active").collect().toSeq ==
      Seq(Row(town, meterType, active.getOrElse(true))))
    val details = h.published.head.get("meter")
    assert(details.get("location").asText() == town && details.get("meterType").asText() == meterType)
  }
}
