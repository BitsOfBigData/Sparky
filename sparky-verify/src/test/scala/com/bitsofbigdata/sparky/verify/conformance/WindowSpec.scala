package com.bitsofbigdata.sparky.verify.conformance

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll

/**
 * Window functions (tiny M3 windows suite). Window AGGREGATES were wrong in the tiny interpreter
 * and only failed fast there; on Spark's own operators they are correctness tests again.
 */
class WindowSpec extends DualModeSuite with BeforeAndAfterAll {

  private def orders: DataFrame = spark.read.parquet(workDir.resolve("orders").toString) // (id 0..99, k = id % 4, v = id * 10.0)

  override def beforeAll(): Unit = {
    val s = spark
    import s.implicits._
    Seq.range(0L, 100L).map(id => (id, (id % 4).toInt, id * 10.0)).toDF("id", "k", "v")
      .repartition(3).write.parquet(workDir.resolve("orders").toString)
  }

  private val ids = Seq.range(0L, 100L)

  dualTest("row_number over a global ordering") {
    val out = orders.withColumn("rn", row_number().over(Window.orderBy(col("id"))))
      .filter(col("rn") <= 5).select("rn", "id").collect().map(r => (r.getInt(0), r.getLong(1))).sortBy(_._1).toSeq
    assert(out == Seq(1, 2, 3, 4, 5).zip(Seq.range(0L, 5L)))
  }

  dualTest("rank / dense_rank / row_number per partition") {
    val w = Window.partitionBy(col("k")).orderBy(col("id"))
    val out = orders.where(col("k") === 0 && col("id") < 12)
      .select(row_number().over(w), rank().over(w), dense_rank().over(w))
      .collect().map(r => (r.getInt(0), r.getInt(1), r.getInt(2))).sortBy(_._1).toSeq
    assert(out == Seq((1, 1, 1), (2, 2, 2), (3, 3, 3)))
  }

  dualTest("ntile and percent_rank") {
    val w = Window.orderBy(col("id"))
    val out = orders.filter(col("id") < 8).select(col("id"), ntile(2).over(w), percent_rank().over(w))
      .collect().map(r => (r.getLong(0), r.getInt(1), r.getDouble(2))).sortBy(_._1).toSeq
    assert(out.map(_._2) == Seq(1, 1, 1, 1, 2, 2, 2, 2))
    assert(out.map(_._3) == (0 until 8).map(_ / 7.0))
  }

  dualTest("lead and lag") {
    val w = Window.orderBy(col("id"))
    val out = orders.filter(col("id") < 4).select(col("id"), lead(col("id"), 1).over(w), lag(col("id"), 1).over(w))
      .orderBy("id").collect().toSeq
      .map(r => (r.getLong(0), if (r.isNullAt(1)) -1L else r.getLong(1), if (r.isNullAt(2)) -1L else r.getLong(2)))
    assert(out == Seq((0L, 1L, -1L), (1L, 2L, 0L), (2L, 3L, 1L), (3L, -1L, 2L)))
  }

  dualTest("window aggregate: whole-partition count") {
    val out = orders.select(col("k"), count(lit(1)).over(Window.partitionBy("k")).as("cnt"))
      .distinct().collect().map(r => (r.getInt(0), r.getLong(1))).sortBy(_._1).toSeq
    assert(out == (0 until 4).map(k => (k, 25L)))
  }

  dualTest("window aggregate: running sum (unbounded preceding .. current row)") {
    val w = Window.partitionBy("k").orderBy("id")
    val out = orders.where(col("k") === 1).select(col("id"), sum("v").over(w))
      .collect().map(r => (r.getLong(0), r.getDouble(1))).sortBy(_._1).toSeq
    val k1 = ids.filter(_ % 4 == 1)
    assert(out == k1.zip(k1.map(_ * 10.0).scanLeft(0.0)(_ + _).tail))
  }

  dualTest("window aggregate: sliding rows frame") {
    val w = Window.orderBy("id").rowsBetween(-1, 1)
    val out = orders.filter(col("id") < 5).select(col("id"), sum("id").over(w))
      .collect().map(r => (r.getLong(0), r.getLong(1))).sortBy(_._1).toSeq
    assert(out == Seq((0L, 1L), (1L, 3L), (2L, 6L), (3L, 9L), (4L, 7L)))
  }

  dualTest("window aggregate: range frame with avg, min, max") {
    val w = Window.partitionBy("k").orderBy("id").rangeBetween(-8, 0)
    val out = orders.select(col("id"), avg("v").over(w), min("id").over(w), max("id").over(w))
      .collect().map(r => (r.getLong(0), r.getDouble(1), r.getLong(2), r.getLong(3))).sortBy(_._1).toSeq
    val expected = ids.map { id =>
      val frame = ids.filter(o => o % 4 == id % 4 && o >= id - 8 && o <= id)
      (id, frame.map(_ * 10.0).sum / frame.size, frame.min, frame.max)
    }
    assert(out == expected)
  }

  dualTest("window over an aggregate (two different partitionings)") {
    val perK = orders.groupBy("k").agg(sum("v").as("total"))
    val out = perK.select(col("k"), rank().over(Window.orderBy(col("total").desc)).as("r"))
      .collect().map(r => (r.getInt(0), r.getInt(1))).sortBy(_._1).toSeq
    assert(out == Seq((0, 4), (1, 3), (2, 2), (3, 1)))
  }
}
