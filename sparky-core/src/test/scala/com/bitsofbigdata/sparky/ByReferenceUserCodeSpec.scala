package com.bitsofbigdata.sparky

import java.nio.file.Files

import org.apache.spark.SparkException
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** The defaults of `ByReferenceSpec` with user functions; outside `org.apache.spark`, whose lambdas count as Spark's own. */
object ByReferenceUserCodeSpec {
  private def entriesOf(conf: org.apache.hadoop.conf.Configuration): Map[String, String] = {
    val all = Map.newBuilder[String, String]
    conf.forEach(e => all += e.getKey -> e.getValue)
    all.result()
  }
}

class ByReferenceUserCodeSpec extends AnyFunSuite with BeforeAndAfterAll {
  import ByReferenceUserCodeSpec.entriesOf
  private lazy val spark = SparkySession.builder().profile(SparkyProfiles.patchedEngine()).getOrCreate()
  override def afterAll(): Unit = spark.stop()
  private class NotSerializable { val n = 1 }

  test("every task of a job with user functions gets its own Hadoop configuration") {
    val onDriver = new org.apache.hadoop.conf.Configuration(spark.sparkContext.hadoopConfiguration)
    onDriver.set("sparky.test", "driver")
    val expected = entriesOf(onDriver)
    val held = new org.apache.spark.util.SerializableConfiguration(onDriver)
    val rows = spark.sparkContext.parallelize(1 to 3, 3).map { i =>
      val conf = held.value
      val before = entriesOf(conf)
      conf.set("sparky.test", s"task $i")
      before
    }.collect()
    assert(rows.toSeq == Seq(expected, expected, expected) && expected.size > 100)
    assert(onDriver.get("sparky.test") == "driver")
  }

  test("inline jobs with user functions, which run on serialized copies, read scans and cannot change driver objects") {
    val path = Files.createTempDirectory("by-ref").resolve("u").toString
    spark.range(0, 50, 1, 2).write.parquet(path)
    val df = spark.read.parquet(path)
    val seen = scala.collection.mutable.ArrayBuffer.empty[Long]
    val plusOne = org.apache.spark.sql.functions.udf { (x: Long) => seen += x; x + 1 }
    for (_ <- 1 to 2) {
      assert(df.select(plusOne(df("id"))).collect().map(_.getLong(0)).sorted.toSeq == (1L to 50L))
      assert(df.rdd.map { r => seen += r.getLong(0); r.getLong(0) }.collect().sorted.toSeq == (0L until 50L))
      System.gc()
    }
    assert(seen.isEmpty)
    val bad = new NotSerializable
    val e = intercept[SparkException](df.rdd.map(_.getLong(0) + bad.n).collect())
    assert(e.getMessage.contains("not serializable"), e)
  }

  test("user closures are still cleaned and checked where Spark serializes them") {
    val bad = new NotSerializable
    val e = intercept[SparkException](spark.sparkContext.parallelize(1 to 3).map(i => (i, i + bad.n)).reduceByKey(_ + _).collect())
    assert(e.getMessage.contains("not serializable") || e.getCause.isInstanceOf[java.io.NotSerializableException], e)
    val outer = 5
    assert(spark.sparkContext.parallelize(1 to 3).map(i => i -> { val f = (x: Int) => x + outer; f(i) }).reduceByKey(_ + _).collect().toMap ==
      Map(1 -> 6, 2 -> 7, 3 -> 8))
  }
}
