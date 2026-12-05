package com.bitsofbigdata.sparky.iotanalytics

/** What the source does with the input: malformed records, a backlog in several batches. */
class InputSpec extends AnalyticsSuite {

  test("records that are not readings are skipped") {
    val a = newAnalytics()
    a.send("M-1", "not json")
    a.send("M-1", s"""{"meterNumber":"M-1","readingTimestamp":"${at(1)}"}""")    // no value
    a.send("M-1", s"""{"meterNumber":"M-1","value":3.0}""")                      // no timestamp
    a.send("M-1", s"""{"readingTimestamp":"${at(1)}","value":3.0}""")              // no meter
    a.reading("M-1", at(2), 6.0)
    a.run()
    assert(a.latest("M-1").readings == 1)
  }

  test("a backlog read in several batches (maxOffsetsPerTrigger) gives the same stats") {
    val a = newAnalytics(kafkaOptions = Map("maxOffsetsPerTrigger" -> "3"))
    (1 to 7).foreach(i => a.reading("M-1", at(i), i.toDouble))
    val batches = a.run()
    assert(batches.map(_.numInputRows) == Seq(3L, 3L, 1L))
    assert(a.latest("M-1") == Stats("M-1", 7, 1.0, at(1), 7.0, at(7), at(1), at(7)))
    assert(a.published.size == 3) // one update per batch
  }
}
