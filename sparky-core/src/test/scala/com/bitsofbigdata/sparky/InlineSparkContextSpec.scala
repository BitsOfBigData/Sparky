package com.bitsofbigdata.sparky

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.scalatest.funsuite.AnyFunSuite

/** Inline jobs of [[InlineSparkContext]]: what runs inline, what falls back, and that results and errors are Spark's. */
class InlineSparkContextSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = SparkySession.builder().profile(SparkyProfiles.patchedEngine()).appName("inline-context-spec").getOrCreate()
  private lazy val stats = JobStats.attach(spark.sparkContext)

  private def measure[T](body: => T): (T, JobCounts) = { stats; stats.measure(body) }

  test("the session runs on an InlineSparkContext and plain SparkSession.builder().getOrCreate() returns it") {
    assert(spark.sparkContext.isInstanceOf[InlineSparkContext])
    val adopted = SparkSession.builder().appName("code-under-test").getOrCreate()
    assert(adopted eq spark)
    assert(adopted.sparkContext.isInstanceOf[InlineSparkContext])
  }

  test("queries run inline: one job, no DAGScheduler job") {
    val s = spark
    import s.implicits._
    val df = Seq((1, "a"), (2, "b"), (1, "c")).toDF("k", "v")
    val (rows, c) = measure(df.groupBy("k").agg(count("*"), max("v")).orderBy("k").collect())
    assert(rows.map(r => (r.getInt(0), r.getLong(1), r.getString(2))).toSeq == Seq((1, 2L, "c"), (2, 1L, "b")))
    assert(c == JobCounts(1, 1, 1, 0, inlineJobs = 1), c.toString)
  }

  test("the same plan executed twice, and RDD API jobs") {
    val df = spark.range(10).selectExpr("id % 3 AS k").groupBy("k").count().orderBy("k")
    assert(df.collect().toSeq == df.collect().toSeq)
    val (n, c) = measure(spark.sparkContext.parallelize(1 to 100, 4).map(_ * 2).filter(_ % 3 == 0).count())
    assert(n == 33 && c.inlineJobs == 1 && c.tasks == 4 && c.schedulerJobs == 0, c.toString)
  }

  test("a job with a shuffle (repartition(n)) falls back to the DAGScheduler") {
    val ctx = spark.sparkContext.asInstanceOf[InlineSparkContext]
    val before = ctx.fallbackJobs
    val (n, c) = measure(spark.range(10).repartition(3).count())
    assert(n == 10)
    assert(c.schedulerJobs >= 1 && c.multiStageJobs >= 1, c.toString)
    assert(ctx.fallbackJobs > before)
  }

  test("user-facing errors surface as with the DAGScheduler; others are wrapped as a job failure") {
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try {
      val e = intercept[ArithmeticException](spark.range(3).selectExpr("1 / (id - 1)").collect())
      assert(org.apache.spark.sql.sparky.SparkSessionCompat.errorCondition(e.asInstanceOf[SparkThrowable]) == "DIVIDE_BY_ZERO")
    } finally spark.conf.unset("spark.sql.ansi.enabled")
    val boom = udf((i: Long) => if (i == 2) throw new IllegalStateException("boom") else i)
    val e2 = intercept[SparkException](spark.range(3).select(boom(col("id"))).collect())
    assert(Iterator.iterate[Throwable](e2)(_.getCause).takeWhile(_ != null).exists(_.getMessage.contains("boom")))
  }

  test("cache, localCheckpoint and accumulators") {
    val df = spark.range(20).selectExpr("id", "id * 2 AS d").persist(StorageLevel.MEMORY_ONLY)
    try {
      assert(df.count() == 20)
      assert(df.agg(sum("d")).first().getLong(0) == 380)
      val cp = spark.range(5).toDF("id").localCheckpoint()
      assert(cp.collect().map(_.getLong(0)).toSeq == Seq(0L, 1L, 2L, 3L, 4L))
      val acc = spark.sparkContext.longAccumulator("seen")
      spark.range(7).foreach(_ => acc.add(1))
      assert(acc.value == 7)
    } finally df.unpersist()
  }

  test("parquet write and read run inline (output commit coordination)") {
    val dir = java.nio.file.Files.createTempDirectory("nano-parquet").resolve("t").toString
    val (_, c) = measure(spark.range(5).write.parquet(dir))
    assert(c.schedulerJobs == 0, c.toString)
    assert(spark.read.parquet(dir).count() == 5)
  }

  test("inline can be switched off per session") {
    spark.conf.set(SparkyConf.InlineEnabled, "false")
    try {
      val (_, c) = measure(spark.range(10).groupBy().count().collect())
      assert(c.inlineJobs == 0 && c.schedulerJobs == 1, c.toString)
    } finally spark.conf.unset(SparkyConf.InlineEnabled)
  }

  test("a broadcast join runs its broadcast job inline too") {
    val s = spark
    import s.implicits._
    val small = Seq((1, "x"), (2, "y")).toDF("k", "name")
    val big = spark.range(10).selectExpr("cast(id % 3 AS INT) AS k")
    val (rows, c) = measure(big.join(broadcast(small), "k").count())
    assert(rows == 6)
    assert(c.schedulerJobs == 0 && c.inlineJobs == 2, c.toString)
  }
}
