package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import java.time.{Duration, Instant}

import org.apache.spark.sql.Row

/** Enrichment with meter details, validation, last_reading. */
class ReadingSpec extends IotHubSuite {

  test("readings are published with the meter details from Delta") {
    val hub = newHub()
    hub.meter("M-1", location = "Gdynia", deviceId = "dev-7", meterType = "gas")
    hub.run()
    hub.reading("M-1", at(5), 4.0)
    hub.run()
    val msg = hub.published.loneElement
    assert(msg.get("meter").get("deviceId").asText() == "dev-7")
    assert(msg.get("meter").get("location").asText() == "Gdynia")
    assert(msg.get("meter").get("meterType").asText() == "gas")
  }

  test("a reading of an unknown meter is rejected") {
    val hub = newHub()
    hub.reading("M-404", at(5), 4.0)
    val report = hub.runBatch()
    assert(report.rejected == 1 && report.published == 0, report)
    assertRows(hub.rejected.select("reason"))(Row("unknown meter"))
    assert(hub.readings.isEmpty && hub.published.isEmpty)
  }

  test("validation: value not less than 0 (0 is fine), value required") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(1), -0.5)
    hub.reading("M-1", at(2), 0.0)
    hub.sendReading("M-1", s"""{"meterNumber":"M-1","readingTimestamp":"${at(3)}"}""")
    val report = hub.runBatch()
    assert(report.rejected == 2 && report.published == 1, report)
    assertRows(hub.rejected.select("reason"))(Row("value must not be less than 0.0"), Row("value is required"))
    assert(hub.versions("M-1") == Seq((at(2), 0.0, 1)))
  }

  test("validation: a reading from the future is rejected, a small clock skew is accepted") {
    val hub = newHub()
    hub.meter("M-1")
    val now = Instant.now()
    hub.reading("M-1", now.plus(Duration.ofDays(1)), 1.0)
    hub.reading("M-1", now.plus(Duration.ofMinutes(1)), 2.0)
    val report = hub.runBatch()
    assert(report.rejected == 1 && report.published == 1, report)
    assertRows(hub.rejected.select("reason"))(Row("readingTimestamp must not be in the future"))
  }

  test("a reading breaking several rules lists every reason") {
    val hub = newHub()
    hub.reading("M-404", Instant.now().plus(Duration.ofDays(2)), -1)
    hub.runBatch()
    assertRows(hub.rejected.select("reason"))(
      Row("unknown meter; value must not be less than 0.0; readingTimestamp must not be in the future"))
  }

  test("last_reading holds the newest reading of every meter") {
    val hub = newHub()
    hub.meter("M-1")
    hub.meter("M-2")
    Seq(10 -> 1.0, 30 -> 3.0, 20 -> 2.0).foreach { case (m, v) => hub.reading("M-1", at(m), v) }
    hub.reading("M-2", at(5), 9.0)
    hub.runBatch()
    assert(hub.lastReading("M-1") == ((at(30), 3.0, 1)))
    assert(hub.lastReading("M-2") == ((at(5), 9.0, 1)))
  }

  test("last_reading moves forward with newer readings, not back with late ones") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(30), 3.0)
    hub.run()
    hub.reading("M-1", at(40), 4.0)
    hub.run()
    assert(hub.lastReading("M-1") == ((at(40), 4.0, 1)))
    hub.reading("M-1", at(10), 1.0)
    hub.run()
    assert(hub.lastReading("M-1") == ((at(40), 4.0, 1)))
    assert(hub.versions("M-1").map(_._1) == Seq(at(10), at(30), at(40)))
  }
}
