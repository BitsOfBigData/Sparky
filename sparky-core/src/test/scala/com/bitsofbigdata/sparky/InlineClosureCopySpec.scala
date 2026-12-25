package com.bitsofbigdata.sparky

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.SparkException
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class NotSerializableThing { def plus(i: Long): Long = i + 1 }

class InlineClosureCopySpec extends AnyFunSuite {
  private def withSession(copy: Boolean)(f: SparkSession => Unit): Unit = {
    val s = SparkySession.builder().profile(SparkyProfiles.patchedEngine()).config(SparkyConf.InlineCopyClosures, copy.toString).getOrCreate()
    try f(s) finally s.stop()
  }

  test("copies: driver objects stay unchanged, closures must be serializable, accumulators and results are right") {
    withSession(copy = true) { s =>
      import s.implicits._
      val seen = new java.util.ArrayList[Int]()
      s.range(5).as[Long].foreach { x => seen.add(x.toInt); () }
      s.range(5).as[Long].map { x => seen.add(x.toInt); x }.collect()
      s.sparkContext.parallelize(1 to 5).foreach(x => seen.add(x))
      val udf = org.apache.spark.sql.functions.udf((x: Long) => { seen.add(1); x + 1 })
      assert(s.range(5).select(udf($"id")).as[Long].collect().toSeq == Seq(1, 2, 3, 4, 5))
      assert(seen.size == 0)

      val thing = new NotSerializableThing
      for (job <- Seq[() => Any](() => s.range(5).as[Long].map(x => thing.plus(x)).collect(),
          () => s.range(5).as[Long].foreach { x => thing.plus(x); () },
          () => s.sparkContext.parallelize(1 to 5).map(x => thing.plus(x)).collect())) {
        val e = intercept[SparkException](job())
        assert(e.getMessage.contains("Task not serializable"), e)
      }

      val acc = s.sparkContext.longAccumulator("n")
      s.range(5).as[Long].foreach { x => acc.add(x) }
      assert(acc.value == 10)
      intercept[SparkException](s.sparkContext.parallelize(1 to 3, 1).foreach { x => acc.add(100); if (x == 2) sys.error("no") })
      assert(acc.value == 10, "a failed task does not count")

      val df = s.range(100).orderBy($"id".desc).toDF()
      assert(df.collect().head.getLong(0) == 99 && df.rdd.map(_.getLong(0)).collect().last == 0 && df.collect().length == 100)
      val cached = s.range(10).selectExpr("id * 2 as x").cache()
      assert(cached.count() == 10 && cached.filter("x > 10").count() == 4)
    }
  }

  test("without copies a closure changes driver objects (what patchedEngine hides)") {
    withSession(copy = false) { s =>
      import s.implicits._
      val seen = new AtomicInteger()
      s.range(5).as[Long].foreach { _ => seen.incrementAndGet(); () }
      assert(seen.get == 5)
    }
  }

  test("only jobs with user functions are copied") {
    withSession(copy = true) { s =>
      import s.implicits._
      import org.apache.spark.scheduler.UserCode.isIn
      import org.apache.spark.sql.functions._
      val none = "" // no closure at the end of the job
      val dir = java.nio.file.Files.createTempDirectory("user-code").resolve("t").toString
      s.range(100).selectExpr("id", "id % 3 as k").write.parquet(dir)
      val t = s.read.parquet(dir)
      val plain = Seq(t, t.filter("id > 3").selectExpr("id + 1"), t.groupBy("k").agg(sum("id"), collect_list("id")),
        t.orderBy(col("id").desc).limit(5), t.join(t.withColumnRenamed("id", "o"), "k"),
        t.selectExpr("transform(array(id), x -> x + 1)"), t.selectExpr("sum(id) over (partition by k)"), Seq((1, "a")).toDF())
      plain.foreach(df => assert(!isIn(df.queryExecution.toRdd, none), df.queryExecution.executedPlan))
      val plus = udf((x: Long) => x + 1)
      s.udf.register("java_plus", new org.apache.spark.sql.api.java.UDF1[Long, Long] { def call(x: Long): Long = x + 1 },
        org.apache.spark.sql.types.LongType)
      val agg = new org.apache.spark.sql.expressions.Aggregator[Long, Long, Long] {
        def zero = 0L; def reduce(b: Long, a: Long) = b + a; def merge(a: Long, b: Long) = a + b; def finish(r: Long) = r
        def bufferEncoder = org.apache.spark.sql.Encoders.scalaLong; def outputEncoder = org.apache.spark.sql.Encoders.scalaLong
      }
      val user = Seq(t.select(plus(col("id"))), t.filter(plus(col("id")) > 3), t.orderBy(plus(col("id"))), t.selectExpr("java_plus(id)"),
        t.groupBy("k").agg(max(plus(col("id")))), t.groupBy(plus(col("k"))).count(), t.agg(udaf(agg).apply(col("id"))),
        t.select("id").as[Long].map(_ + 1).toDF(), t.select("id").as[Long].filter((x: Long) => x > 1).toDF(),
        t.select("id").as[Long].flatMap(x => Seq(x)).toDF(), t.select("id").as[Long].groupByKey(_ % 2).mapGroups((k, v) => k + v.size).toDF(),
        t.select("id").as[Long].groupByKey(_ % 2).reduceGroups(_ + _).toDF(), t.select("id").as[Long].select(agg.toColumn).toDF(),
        t.join(t.withColumnRenamed("id", "o"), plus(col("id")) === col("o")))
      user.foreach(df => assert(isIn(df.queryExecution.toRdd, none), df.queryExecution.executedPlan))
      val r = s.sparkContext.parallelize(1 to 3)
      assert(!isIn(r, none) && isIn(r.map(_ + 1), none) && isIn(r.map(_ + 1).zipWithIndex(), none) && isIn(r, (x: Int) => x))
      assert(!isIn(t.rdd, none) && isIn(t.rdd.map(_.getLong(0)), none))
    }
  }

  test("a job with user functions runs over a plan that already ran without copies") {
    withSession(copy = true) { s =>
      import s.implicits._
      val sorted = s.range(50).orderBy($"id".desc)
      assert(sorted.collect().head == 49 && sorted.collect().length == 50)
      assert(sorted.rdd.map(_ + 1).collect().toSeq.head == 50L && sorted.map(_ + 1).collect().head == 50L)
      val rdd = sorted.queryExecution.toRdd
      assert(rdd.count() == 50 && rdd.map(_.getLong(0)).collect().head == 49)
    }
  }

  test("every Sparky setting is a SparkyOptions constant with a unique key") {
    val keys = classOf[SparkyOptions].getFields.map(_.get(null).toString)
    assert(keys.distinct.length == keys.length && keys.forall(_.startsWith("spark.sparky.")))
    val used = SparkyProfiles.patchedEngine().settings.keys.filter(_.startsWith("spark.sparky.")).toSet -- Set(SparkyConf.Profile, SparkyConf.Components)
    assert((used -- keys).isEmpty)
  }
}
