package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import java.time.Instant

/** Output topic format, idempotent replays, restarts from the checkpoint. */
class DeliverySpec extends IotHubSuite {

  test("a new reading is published with currentVersion and previousVersion = null") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(10), 1.5, unit = "m3", ingressAt = at(100))
    hub.runBatch()
    val msg = hub.published.loneElement
    assert(msg.get("meterNumber").asText() == "M-1")
    assert(ts(msg, "readingTimestamp") == at(10))
    val current = msg.get("currentVersion")
    assert(current.get("value").asDouble() == 1.5 && current.get("unit").asText() == "m3")
    assert(current.get("version").asInt() == 1 && ts(current, "ingressTimestamp") == at(100))
    assert(msg.has("previousVersion") && msg.get("previousVersion").isNull)
  }

  test("replaying a batch (same batchId) changes nothing in Delta and publishes nothing again") {
    val hub = newHub()
    Tables.ensure(spark, hub.config)
    val messages: Seq[IotMessage] = Seq(
      MeterMessage("M-1", "d-1", "Gdansk", "electricity", active = true, at(0), "devices", at(100), 0, 0),
      ReadingMessage("M-1", at(10), Some(1.0), Some("kWh"), "readings", at(101), 0, 0),
      ReadingMessage("M-1", at(20), Some(-1.0), Some("kWh"), "readings", at(102), 0, 1))
    val processor = new BatchProcessor(hub.config)
    def batch = spark.createDataset(messages)(IotMessage.encoder)
    val first = processor.process(batch, 7L)
    assert(first.published == 1 && first.rejected == 1, first)
    val replay = processor.process(batch, 7L)
    assert(replay.published == 0 && replay.duplicates == 1, replay)
    assert(hub.readings.count() == 1 && hub.rejected.count() == 1 && hub.meters.count() == 1)
    assert(hub.published.size == 1)
  }

  test("a restarted query continues from its checkpoint: only new messages are processed") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(10), 1.0)
    hub.run()
    hub.reading("M-1", at(20), 2.0)
    val second = hub.run().filter(_.readings > 0)
    assert(second.map(_.readings).sum == 1, second)
    assert(hub.versions("M-1").map(_._1) == Seq(at(10), at(20)))
    assert(hub.published.size == 2)
  }

  test("an empty run touches nothing") {
    val hub = newHub()
    val reports = hub.run()
    assert(reports.forall(r => r.readings == 0 && r.published == 0), reports)
    assert(hub.readings.isEmpty && hub.published.isEmpty)
  }

  test("many meters in one batch: every meter gets its own last reading and messages are keyed by meter") {
    val hub = newHub()
    val meters = (1 to 25).map(i => f"M-$i%03d")
    meters.foreach(m => hub.meter(m))
    for (m <- meters; minute <- Seq(10, 20)) hub.reading(m, at(minute), minute.toDouble)
    val report = hub.runBatch()
    assert(report.published == 50 && report.rejected == 0, report)
    assert(hub.lastReadings.count() == 25)
    assert(hub.lastReadings.where("value = 20.0").count() == 25)
    val keys = spark.read.format("kafka").option("kafka.bootstrap.servers", hub.config.bootstrapServers)
      .option("subscribe", hub.config.outputTopic).option("startingOffsets", "earliest").load()
      .selectExpr("CAST(key AS STRING)").distinct().count()
    assert(keys == 25)
    assert(Instant.now().isAfter(at(20)))
  }
}
