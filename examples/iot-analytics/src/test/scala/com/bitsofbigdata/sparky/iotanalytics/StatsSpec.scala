package com.bitsofbigdata.sparky.iotanalytics

/** Per-meter statistics and the state that carries them across runs. */
class StatsSpec extends AnalyticsSuite {

  test("min, max, count and first/last reading per meter") {
    val a = newAnalytics()
    a.reading("M-1", at(1), 5.0)
    a.reading("M-1", at(2), 2.5)
    a.reading("M-1", at(3), 7.25)
    a.reading("M-2", at(1), 1.0)
    a.run()
    assert(a.latest == Map(
      "M-1" -> Stats("M-1", 3, 2.5, at(2), 7.25, at(3), at(1), at(3)),
      "M-2" -> Stats("M-2", 1, 1.0, at(1), 1.0, at(1), at(1), at(1))))
  }

  test("the state survives a restart from the checkpoint; only changed meters are published") {
    val a = newAnalytics()
    a.reading("M-1", at(1), 5.0)
    a.reading("M-2", at(1), 3.0)
    a.run()
    assert(a.published.size == 2)

    a.reading("M-1", at(10), 9.0) // a new query, same checkpoint: the state is restored
    a.reading("M-1", at(0), 1.0)  // an older reading still counts for min and firstReadingAt
    a.run()
    val second = a.published.drop(2).map(Stats.of)
    assert(second.loneElement == Stats("M-1", 3, 1.0, at(0), 9.0, at(10), at(0), at(10)))
  }

  test("on equal values the earlier reading is minAt / maxAt, in any order") {
    val a = newAnalytics()
    a.reading("M-1", at(5), 4.0)
    a.reading("M-1", at(2), 4.0)
    a.reading("M-1", at(8), 4.0)
    a.run()
    val s = a.latest("M-1")
    assert(s.minAt == at(2) && s.maxAt == at(2) && s.readings == 3, s)
  }
}
