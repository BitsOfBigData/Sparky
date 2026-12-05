package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import org.apache.spark.sql.Row

/** Records whose typed processing throws go to the error topic, the rest of the batch goes on. */
class ErrorTopicSpec extends IotHubSuite {

  test("a reading too large for a double goes to the error topic; the rest of the batch is published") {
    val hub = newHub()
    hub.meter("M-1")
    hub.run()

    hub.reading("M-1", at(1), 1.25)
    // The edge case: `1e400` is a valid JSON number, but larger than any double. Jackson reads it
    // as Infinity without an error, and `isNumber` is true, so MessageParser accepts the reading
    // (value = Infinity) instead of making it a MalformedMessage. The typed step
    // ReadingValidation.normalize then rounds the value with BigDecimal, which has no infinity:
    // NumberFormatException. Without ErrorReporter the task would fail, the query with it, and
    // every restart would replay the same batch and fail again.
    hub.sendReading("M-1", s"""{"meterNumber":"M-1","readingTimestamp":"${at(2)}","value":1e400,"unit":"kWh"}""")
    hub.reading("M-1", at(3), 3.0004) // rounded to the meter's precision: 3.0
    val report = hub.runBatch()

    // The query did not fail; the bad reading is neither rejected (it never reached the rules)
    // nor published.
    assert(report.readings == 2 && report.rejected == 0 && report.published == 2, report)
    assert(hub.versions("M-1") == Seq((at(1), 1.25, 1), (at(3), 3.0, 1)))
    assert(hub.rejected.isEmpty)

    val error = hub.errors.loneElement
    assert(error.get("topic").asText() == hub.config.readingsTopic)
    assert(error.get("offset").asLong() == 1L) // second record of the readings topic
    assert(error.get("error").asText() == classOf[NumberFormatException].getName)
    assert(error.get("input").asText().contains("Some(Infinity)"), error)
  }

  test("valid batches send nothing to the error topic") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(1), 1.0)
    hub.reading("M-404", at(1), 1.0) // rejected by a rule: Delta table `rejected`, not the error topic
    val report = hub.runBatch()
    assert(report.published == 1 && report.rejected == 1, report)
    assertRows(hub.rejected.select("reason"))(Row("unknown meter"))
    assert(hub.errors.isEmpty)
  }
}
