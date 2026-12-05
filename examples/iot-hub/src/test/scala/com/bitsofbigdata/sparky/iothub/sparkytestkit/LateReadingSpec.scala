package com.bitsofbigdata.sparky.iothub
package sparkytestkit

/**
 * Readings not newer than their meter's last reading: history in [oldest reading of the batch, now()]
 * is loaded from Delta and every reading is compared with its current version.
 */
class LateReadingSpec extends IotHubSuite {

  test("no late readings: history is not loaded") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(10), 1.0)
    hub.run()
    hub.reading("M-1", at(20), 2.0)
    val report = hub.runBatch()
    assert(report.lateReadings == 0 && !report.historyLoaded && report.newReadings == 1, report)
  }

  test("a late reading with a new value becomes version 2 with the stored one as previousVersion") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(10), 1.0)
    hub.reading("M-1", at(20), 2.0)
    hub.run()
    hub.reading("M-1", at(10), 1.25)
    val report = hub.runBatch()
    assert(report.lateReadings == 1 && report.historyLoaded && report.changedReadings == 1, report)
    assert(hub.versions("M-1") == Seq((at(10), 1.0, 1), (at(10), 1.25, 2), (at(20), 2.0, 1)))
    val msg = hub.published.last
    assert(msg.get("currentVersion").get("value").asDouble() == 1.25 && msg.get("currentVersion").get("version").asInt() == 2)
    assert(msg.get("previousVersion").get("value").asDouble() == 1.0 && msg.get("previousVersion").get("version").asInt() == 1)
  }

  test("a late reading equal to the stored one is a duplicate: not published, not appended") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(10), 1.0)
    hub.reading("M-1", at(20), 2.0)
    hub.run()
    val publishedBefore = hub.published.size
    hub.reading("M-1", at(10), 1.0)
    val report = hub.runBatch()
    assert(report.duplicates == 1 && report.published == 0, report)
    assert(hub.published.size == publishedBefore)
    assert(hub.versions("M-1").size == 2)
  }

  test("the current version in Delta is the newest by ingressTimestamp") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(30), 3.0)
    hub.reading("M-1", at(10), 1.0)
    hub.run()
    hub.reading("M-1", at(10), 1.1)
    hub.run()
    hub.reading("M-1", at(10), 1.2)
    hub.run()
    // re-sending version 2's value is a change against version 3, not a duplicate of version 2
    hub.reading("M-1", at(10), 1.1)
    val report = hub.runBatch()
    assert(report.changedReadings == 1, report)
    val msg = hub.published.last
    assert(msg.get("previousVersion").get("value").asDouble() == 1.2 && msg.get("previousVersion").get("version").asInt() == 3)
    assert(msg.get("currentVersion").get("version").asInt() == 4)
  }

  test("duplicates within one batch: the newest Kafka ingress wins, one version") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(10), 1.0, ingressAt = at(100))
    hub.reading("M-1", at(10), 3.0, ingressAt = at(300))
    hub.reading("M-1", at(10), 2.0, ingressAt = at(200))
    hub.runBatch()
    assert(hub.versions("M-1") == Seq((at(10), 3.0, 1)))
    assert(hub.published.size == 1)
  }

  test("correcting the last reading itself updates last_reading to the new version") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(10), 1.0)
    hub.run()
    hub.reading("M-1", at(10), 1.5)
    val report = hub.runBatch()
    assert(report.lateReadings == 1 && report.changedReadings == 1, report)
    assert(hub.lastReading("M-1") == ((at(10), 1.5, 2)))
  }

  test("only the batch's meters and the window from its oldest reading are compared") {
    val hub = newHub()
    hub.meter("M-1")
    hub.meter("M-2")
    hub.reading("M-1", at(10), 1.0)
    hub.reading("M-1", at(50), 5.0)
    hub.reading("M-2", at(10), 7.0)
    hub.run()
    // late for M-1 (at 20 <= 50), new for M-2 (at 60): one late, nothing else touched
    hub.reading("M-1", at(20), 2.0)
    hub.reading("M-2", at(60), 8.0)
    val report = hub.runBatch()
    assert(report.lateReadings == 1 && report.newReadings == 2 && report.changedReadings == 0, report)
    assert(hub.versions("M-2").map(_._3) == Seq(1, 1))
  }
}
