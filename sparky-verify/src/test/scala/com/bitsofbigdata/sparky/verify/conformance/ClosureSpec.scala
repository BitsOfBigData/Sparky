package com.bitsofbigdata.sparky.verify.conformance

import com.bitsofbigdata.sparky.SparkyOptions
import org.apache.spark.SparkException
import org.apache.spark.sql.functions.{col, udf}

/** Deliberately not `Serializable`. */
class DriverOnlyCounter { def next(x: Long): Long = x + 1 }

/** Tasks work on copies of the user's functions: code that only works because it shares the driver's objects fails here as on stock. */
class ClosureSpec extends DualModeSuite {

  dualTest("closures do not change driver-side objects") {
    val s = spark
    import s.implicits._
    val seen = new java.util.concurrent.ConcurrentLinkedQueue[Long]()
    s.range(5).as[Long].foreach { x => seen.add(x); () }
    assert(s.range(5).as[Long].map { x => seen.add(x); x }.collect().toSeq.sorted == Seq(0L, 1L, 2L, 3L, 4L))
    val add = udf((x: Long) => { seen.add(x); x + 1 })
    assert(s.range(5).select(add(col("id"))).as[Long].collect().toSeq.sorted == Seq(1L, 2L, 3L, 4L, 5L))
    s.sparkContext.parallelize(1L to 5L).foreach { x => seen.add(x); () }
    assert(seen.size == 0)
  }

  dualTest("closures that cannot be serialized fail") {
    val s = spark
    import s.implicits._
    val counter = new DriverOnlyCounter
    val jobs = Seq[() => Any](
      () => s.range(5).as[Long].map(x => counter.next(x)).collect(),
      () => s.range(5).as[Long].foreach { x => counter.next(x); () },
      () => s.sparkContext.parallelize(1L to 5L).map(x => counter.next(x)).collect())
    jobs.foreach { job =>
      val e = intercept[SparkException](job())
      assert(e.getMessage.contains("Task not serializable"), e)
    }
  }

  dualTest("accumulators count successful tasks only") {
    val sc = spark.sparkContext
    val acc = sc.longAccumulator("closure-spec")
    sc.parallelize(1L to 5L, 2).foreach(x => acc.add(x))
    assert(acc.value == 15L)
    intercept[SparkException] {
      sc.parallelize(1 to 3, 1).foreach { x => acc.add(100L); if (x == 2) throw new IllegalStateException("expected") }
    }
    assert(acc.value == 15L)
  }

  dualTest("without copies only patchedEngine lets a closure change a driver-side object") {
    val s = spark
    import s.implicits._
    val seen = new java.util.ArrayList[Int]()
    s.sparkContext.setLocalProperty(SparkyOptions.INLINE_COPY_CLOSURES, "false")
    try s.range(5).as[Long].foreach { x => seen.add(x.toInt); () }
    finally s.sparkContext.setLocalProperty(SparkyOptions.INLINE_COPY_CLOSURES, null)
    assert(seen.size == (if (patchedEngine) 5 else 0))
  }
}
