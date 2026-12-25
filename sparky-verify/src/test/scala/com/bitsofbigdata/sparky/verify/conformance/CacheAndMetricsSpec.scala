package com.bitsofbigdata.sparky.verify.conformance

import java.nio.file.Files

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.execution.FilterExec
import org.apache.spark.sql.functions._

/**
 * persist/cache (tiny M3 cache suite) and SQL metrics (tiny M3 metrics suite, rewritten: tiny's
 * own exec node is gone, Spark's operators report their usual metrics).
 *
 * The cache is proven by deleting the source files outside Spark after materialization: actions
 * through the cached plan must still serve the rows, and after unpersist they must fail.
 */
class CacheAndMetricsSpec extends DualModeSuite {

  private def freshData(): String = {
    val s = spark
    import s.implicits._
    val path = Files.createTempDirectory(workDir, "data").resolve("t").toString
    Seq.range(0L, 10L).toDF("i").write.parquet(path)
    path
  }

  private def deleteFiles(path: String): Unit =
    Files.walk(java.nio.file.Paths.get(path)).iterator().asScala.toSeq.filter(Files.isRegularFile(_)).foreach(Files.delete)

  dualTest("persist serves cached rows after the source files disappear") {
    val path = freshData()
    val df = spark.read.parquet(path)
    df.persist()
    try {
      assert(df.count() == 10L)
      deleteFiles(path)
      assert(df.count() == 10L)
      assert(df.filter(col("i") > 2L).count() == 7L)
      assert(df.groupBy(col("i") % 2L).count().count() == 2L)
    } finally df.unpersist()
    val e = intercept[Exception](df.count())
    assert(e.getMessage.contains("does not exist") || e.getMessage.contains("FILE_NOT_EXIST"), e.getMessage)
  }

  dualTest("actions on a cached plan are one task each in nano") {
    val df = spark.read.parquet(freshData())
    df.persist()
    try {
      oneTask(df.collect())
      oneTask(df.collect())
      oneTask(df.filter(col("i") > 5L).collect())
    } finally df.unpersist()
  }

  dualTest("cacheTable / uncacheTable lifecycle") {
    spark.read.parquet(freshData()).createOrReplaceTempView("cache_t")
    spark.catalog.cacheTable("cache_t")
    try {
      assert(spark.sql("SELECT count(*) FROM cache_t").collect().head.getLong(0) == 10L)
      spark.catalog.uncacheTable("cache_t")
      assert(spark.sql("SELECT count(*) FROM cache_t").collect().head.getLong(0) == 10L)
    } finally spark.catalog.clearCache()
  }

  dualTest("persisted aggregate round-trips") {
    val path = freshData()
    val agg = spark.read.parquet(path).groupBy(col("i") % 3L).sum("i")
    agg.persist()
    try {
      val before = agg.collect().map(r => (r.getLong(0), r.getLong(1))).sortBy(_._1).toSeq
      assert(before == Seq((0L, 18L), (1L, 12L), (2L, 15L)))
      deleteFiles(path)
      assert(agg.collect().map(r => (r.getLong(0), r.getLong(1))).sortBy(_._1).toSeq == before)
    } finally agg.unpersist()
  }

  dualTest("SQL metrics are reported by Spark's operators") {
    val df = spark.range(0, 100).filter(col("id") % 2L === 0L).select(col("id") + 1L)
    assert(df.collect().length == 50)
    val filters = df.queryExecution.executedPlan.collect { case f: FilterExec => f }
    assert(filters.size == 1)
    assert(filters.head.metrics("numOutputRows").value == 50L)
  }
}
