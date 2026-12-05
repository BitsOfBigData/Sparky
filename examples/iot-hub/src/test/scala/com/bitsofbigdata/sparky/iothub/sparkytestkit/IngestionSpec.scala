package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import java.sql.Timestamp
import java.time.Instant

import org.apache.spark.sql.Row

/** Two topics -> JSON map functions -> Kryo-encoded IotMessage -> union -> foreachBatch. */
class IngestionSpec extends IotHubSuite {

  test("devices and readings from both topics arrive in one unioned batch") {
    val hub = newHub()
    hub.meter("M-1")
    hub.meter("M-2")
    hub.reading("M-1", at(10), 1.5)
    hub.reading("M-2", at(10), 2.5)
    val report = hub.runBatch()
    assert(report.meters == 2 && report.readings == 2 && report.rejected == 0, report)
    assertRows(hub.meters.select("meterNumber"))(Row("M-1"), Row("M-2"))
    assertRows(hub.readings.select("meterNumber", "value", "version"))(Row("M-1", 1.5, 1), Row("M-2", 2.5, 1))
  }

  test("the unioned stream is Kryo-encoded: one binary column for every message type") {
    val messages: Seq[IotMessage] = Seq(
      MeterMessage("M-1", "d", "l", "t", active = true, Instant.EPOCH, "devices", Instant.EPOCH, 0, 0),
      ReadingMessage("M-1", Instant.EPOCH, Some(1.0), None, "readings", Instant.EPOCH, 0, 1),
      MalformedMessage("{", "invalid JSON", "readings", Instant.EPOCH, 0, 2))
    val ds = spark.createDataset(messages)(IotMessage.encoder)
    assert(ds.schema.fields.map(_.dataType.typeName).toSeq == Seq("binary"))
    assert(ds.collect().toSeq == messages)
  }

  test("invalid JSON is rejected with its reason, the rest of the batch is processed") {
    val hub = newHub()
    hub.meter("M-1")
    hub.sendReading("M-1", """{"meterNumber": "M-1", "value": """)
    hub.reading("M-1", at(5), 3.0)
    val report = hub.runBatch()
    assert(report.rejected == 1 && report.published == 1, report)
    val rejected = hub.rejected.collect()
    assert(rejected.length == 1)
    assert(rejected.head.getAs[String]("reason").startsWith("invalid JSON"), rejected.head)
    assert(rejected.head.getAs[String]("topic") == hub.config.readingsTopic)
  }

  test("messages with missing or malformed fields are rejected, naming the field") {
    val hub = newHub()
    hub.sendDevice("x", """{"deviceId":"d-1","updatedAt":"2026-01-01T00:00:00Z"}""")
    hub.sendReading("M-1", """{"meterNumber":"M-1","readingTimestamp":"yesterday","value":1}""")
    hub.sendReading("M-1", """{"meterNumber":"M-1","readingTimestamp":"2026-01-01T00:00:00Z","value":"ten"}""")
    hub.sendReading("M-1", """[1, 2, 3]""")
    hub.runBatch()
    assertRows(hub.rejected.select("reason"))(
      Row("missing field 'meterNumber'"),
      Row("field 'readingTimestamp' is not an ISO-8601 instant"),
      Row("field 'value' is not a number"),
      Row("payload is not a JSON object"))
  }

  test("ingress timestamp is the Kafka record timestamp") {
    val hub = newHub()
    val ingress = Instant.parse("2026-03-01T12:00:00Z")
    hub.meter("M-1")
    hub.reading("M-1", at(1), 7.0, ingressAt = ingress)
    hub.runBatch()
    assert(hub.readings.select("ingressTimestamp").head().getAs[Timestamp](0).toInstant == ingress)
  }
}
