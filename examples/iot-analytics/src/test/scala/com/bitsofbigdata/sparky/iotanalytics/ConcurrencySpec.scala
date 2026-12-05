package com.bitsofbigdata.sparky.iotanalytics

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

/** Several streaming queries at the same time, as when suites run in parallel. */
class ConcurrencySpec extends AnalyticsSuite {

  test("queries running at the same time, each on its own broker, see only their own readings") {
    val all = (1 to 4).map { i =>
      val a = newAnalytics()
      (1 to 5).foreach(n => a.reading("M-1", at(n), (i * 100 + n).toDouble))
      a
    }
    Await.result(Future.traverse(all)(a => Future(a.run())), 3.minutes)
    all.zipWithIndex.foreach { case (a, idx) =>
      val i = idx + 1
      assert(a.latest("M-1") == Stats("M-1", 5, i * 100 + 1.0, at(1), i * 100 + 5.0, at(5), at(1), at(5)), a.config)
    }
  }
}
