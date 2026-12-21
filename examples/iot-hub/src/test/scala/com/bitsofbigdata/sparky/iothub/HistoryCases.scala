package com.bitsofbigdata.sparky.iothub

import org.apache.spark.sql.Row

trait HistoryCases extends HubCases {
  // Corrections of older samples must leave the latest reading untouched. Only a
  // correction of the head itself can advance its version without moving time.
  for {
    minute <- Seq(10, 20, 30)
    (label, raw, unit, expected, changed) <- Seq(
      ("meter reset", 0.0, "kWh", 0.0, true),
      ("precision noise", 1.0004, "kWh", 1.0, false),
      ("rounding boundary", 1.0005, "kWh", 1.001, true),
      ("unit correction", 1.0, "Wh", 1.0, true),
      ("unit conversion", 1000.0, "Wh", 1000.0, true),
      ("exact replay", 1.0, "kWh", 1.0, false))
  } test(s"checkpoint restart with $label at minute $minute in a three-sample history") {
    val h = newHub()
    h.meter("A")
    Seq(10, 20, 30).foreach(m => h.reading("A", at(m), 1.0))
    h.runBatch()
    h.reading("A", at(minute), raw, unit)
    val report = h.runBatch()
    assert(report.historyLoaded && report.lateReadings == 1 && report.newReadings == 0, report)
    assert(report.changedReadings == (if (changed) 1 else 0), report)
    assert(report.duplicates == (if (changed) 0 else 1), report)
    val samples = h.versions("A")
    assert(samples.filter(_._3 == 1) == Seq(10, 20, 30).map(m => (at(m), 1.0, 1)))
    assert(samples.filter(_._3 > 1) == Option.when(changed)((at(minute), expected, 2)).toSeq)
    val last = if (changed && minute == 30) (at(30), expected, 2) else (at(30), 1.0, 1)
    assert(h.lastReading("A") == last)
    val messages = h.published
    assert(messages.size == samples.size)
    if (changed) {
      val correction = messages.last
      assert(correction.get("previousVersion").get("unit").asText() == "kWh")
      val current = correction.get("currentVersion")
      assert(current.get("unit").asText() == unit && current.get("value").asDouble() == expected)
      assert(current.get("version").asInt() == 2)
    }
  }

  for {
    stored <- Seq(false, true)
    (rule, update, ingress, expected) <- Seq(
      ("newer device time outranks earlier ingress", 11, 19, "replacement"),
      ("older device time loses despite later ingress", 9, 21, "original"),
      ("equal device time uses later ingress", 10, 19, "original"),
      ("equal timestamps use the Kafka offset", 10, 20, "replacement"))
  } test(s"meter selection when $rule (existing Delta row=$stored)") {
    val h = newHub()
    if (stored) {
      h.meter("A", deviceId = "retired")
      h.runBatch()
    }
    h.meter("A", updatedAt = at(10), ingressAt = at(20), deviceId = "original")
    h.meter("A", updatedAt = at(update), ingressAt = at(ingress), deviceId = "replacement")
    h.reading("A", at(30), 1)
    val report = h.runBatch()
    assert(report.meters == 1 && report.published == 1, report)
    assert(h.meters.select("deviceId").collect().toSeq == Seq(Row(expected)))
    assert(h.published.head.get("meter").get("deviceId").asText() == expected)
  }

  for {
    previous <- Seq(false, true)
    (rule, ingress, second, winner) <- Seq(
      ("later ingress", 21, 3.0, 3.0),
      ("earlier ingress", 19, 3.0, 2.0),
      ("equal ingress with higher offset", 20, 3.0, 3.0),
      ("invalid later sample", 21, -1.0, 2.0))
  } test(s"select a single valid version against $rule (correction=$previous)") {
    val h = newHub()
    h.meter("A")
    if (previous) {
      h.reading("A", at(5), 1.0, ingressAt = at(10))
      h.runBatch()
    }
    h.reading("A", at(5), 2.0, ingressAt = at(20))
    h.reading("A", at(5), second, ingressAt = at(ingress))
    val report = h.runBatch()
    assert(report.published == 1 && report.rejected == (if (second < 0) 1 else 0), report)
    assert(report.historyLoaded == previous)
    val version = if (previous) 2 else 1
    assert(h.versions("A").size == version && h.lastReading("A") == ((at(5), winner, version)))
  }

  // Neighbors share timestamps and keys across several restarts. A fault on
  // one channel must not change the version history of the healthy meter.
  for (fault <- Seq("missing device", "broken payload", "negative", "overflow", "duplicate", "backfill", "correction"))
    test(s"independent meter histories across restart and recovery after $fault") {
      val h = newHub()
      h.meter("healthy")
      h.meter("affected")
      h.reading("healthy", at(10), 1)
      h.reading("affected", at(10), 2)
      h.runBatch()
      h.reading("healthy", at(10), 3)
      fault match {
        case "missing device" => h.reading("unknown", at(10), 4)
        case "broken payload" => h.sendReading("affected", "{")
        case "negative" => h.reading("affected", at(10), -1)
        case "overflow" =>
          h.sendReading("affected", s"""{"meterNumber":"affected","readingTimestamp":"${at(10)}","value":1e400}""")
        case "duplicate" => h.reading("affected", at(10), 2)
        case "backfill" => h.reading("affected", at(5), 4)
        case "correction" => h.reading("affected", at(10), 4)
      }
      val batch = h.runBatch()
      val extra = fault == "backfill" || fault == "correction"
      assert(batch.published == (if (extra) 2 else 1), batch)
      h.reading("affected", at(20), 5)
      val recovery = h.runBatch()
      assert(recovery.published == 1 && recovery.newReadings == 1 && !recovery.historyLoaded, recovery)
      assert(h.versions("healthy") == Seq((at(10), 1.0, 1), (at(10), 3.0, 2)))
      assert(h.lastReading("affected") == ((at(20), 5.0, 1)))
      assert(h.published.size == (if (extra) 5 else 4))
      val rejected = Set("negative", "missing device", "broken payload").contains(fault)
      assert(h.rejected.count() == (if (rejected) 1 else 0))
      assert(h.errors.size == (if (fault == "overflow") 1 else 0))
    }
}
