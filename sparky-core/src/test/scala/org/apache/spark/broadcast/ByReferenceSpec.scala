package org.apache.spark.broadcast

import java.nio.file.Files

import com.bitsofbigdata.sparky.{SparkyProfiles, SparkySession}
import org.apache.hadoop.conf.Configuration
import org.apache.spark.SparkException
import org.apache.spark.util.SerializableConfiguration
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Configuration broadcasts by reference and trusted Spark closures keep results and user-facing errors. */
class ByReferenceSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val spark = SparkySession.builder().profile(SparkyProfiles.patchedEngine()).getOrCreate()
  override def afterAll(): Unit = spark.stop()
  private class NotSerializable { val n = 1 }

  test("configuration broadcasts are by reference, everything else is Spark's") {
    val conf = new Configuration(false); conf.set("a", "1")
    val b = spark.sparkContext.broadcast(new SerializableConfiguration(conf))
    assert(b.isInstanceOf[ByReferenceBroadcast[_]] && b.value.value.get("a") == "1")
    assert(!spark.sparkContext.broadcast(Seq(1)).isInstanceOf[ByReferenceBroadcast[_]])
    intercept[java.io.NotSerializableException](spark.sparkContext.broadcast(new NotSerializable))
    b.destroy()
    assert(intercept[SparkException](b.value).getMessage.contains("destroyed"))
  }

  test("file scans give the same rows inline, through the DAGScheduler, and after a GC") {
    val path = Files.createTempDirectory("by-ref").resolve("t").toString
    spark.range(100).selectExpr("id", "id % 7 as k").write.parquet(path)
    val expected = (0L until 100L).groupBy(_ % 7).map { case (k, v) => k -> v.sum }
    val df = spark.read.parquet(path)
    for (_ <- 1 to 3) {
      assert(df.collect().groupBy(_.getLong(1)).map { case (k, r) => k -> r.map(_.getLong(0)).sum } == expected)
      // reduceByKey: map stages run as serialized DAGScheduler tasks
      val shuffled = df.rdd.map(r => r.getLong(1) -> r.getLong(0)).reduceByKey(_ + _, 3)
      System.gc()
      assert(shuffled.collect().toMap == expected)
    }
    val csv = Files.createTempDirectory("by-ref").resolve("c").toString
    df.write.option("header", "true").csv(csv)
    assert(spark.read.option("header", "true").csv(csv).count() == 100)
  }
}
