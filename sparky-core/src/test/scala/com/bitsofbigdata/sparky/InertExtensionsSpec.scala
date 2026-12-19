package com.bitsofbigdata.sparky

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite

/**
 * sparky-core on the classpath with a plain SparkSession.builder(): Sparky must NOT register any
 * extension or touch the session in any way. Runs in a JVM of its own (build.sbt).
 */
class InertExtensionsSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = SparkSession.builder()
    .master("local[2]").appName("plain-spark").config("spark.ui.enabled", "false").getOrCreate()

  test("plain SparkSession.builder() has no Sparky extensions or profile") {
    assert(!SparkyExtensions.isInstalled(spark))
    assert(SparkySession.profileOf(spark).isEmpty)
    assert(!spark.sparkContext.isInstanceOf[InlineSparkContext])
    assert(!org.apache.spark.sql.internal.SparkyFastSessionStateInstaller.isInstalled(spark))
  }

  test("plans keep their shuffles and results are Spark's") {
    val s = spark
    import s.implicits._
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    val df = Seq((1, 1.0), (2, 2.0), (1, 3.0)).toDF("k", "v").groupBy("k").agg(sum("v")).orderBy("k")
    assert(df.queryExecution.executedPlan.toString.contains("Exchange"))
    assert(df.collect().map(r => (r.getInt(0), r.getDouble(1))).toSeq == Seq((1, 4.0), (2, 2.0)))
  }

  test("SparkySession.builder() refuses to adopt a session without its profile") {
    val e = intercept[IllegalStateException](SparkySession.builder().getOrCreate())
    assert(e.getMessage.contains("no Sparky profile"), e.getMessage)
  }
}
