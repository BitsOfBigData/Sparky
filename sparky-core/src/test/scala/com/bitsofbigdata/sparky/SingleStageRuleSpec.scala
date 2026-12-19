package com.bitsofbigdata.sparky

import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class SingleStageRuleSpec extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark: SparkSession = SparkySession.builder().profile(SparkyProfiles.patchedEngine()).appName("single-stage-spec").getOrCreate()
  private lazy val stats: JobStats = JobStats.attach(spark.sparkContext)
  private lazy val base: String = Files.createTempDirectory("sparky-single-stage").toString

  // Small multi-file parquet inputs, so scans are real file scans (not folded local relations).
  // Created once: `spark.read.parquet` itself runs a schema-inference job, which is not part of
  // the actions measured below.
  private var readings: DataFrame = _
  private var devices: DataFrame = _

  override def beforeAll(): Unit = {
    val s = spark
    import s.implicits._
    (1 to 40).map(i => (s"d${i % 7}", i, i * 1.5)).toDF("device", "seq", "value")
      .repartition(3).write.parquet(s"$base/readings")
    (0 until 5).map(i => (s"d$i", s"site-${i % 2}")).toDF("device", "site")
      .repartition(2).write.parquet(s"$base/devices")
    readings = spark.read.parquet(s"$base/readings")
    devices = spark.read.parquet(s"$base/devices")
    stats.snapshot()
  }

  /** Rows as sorted strings: an order-insensitive multiset comparison. */
  private def rows(df: DataFrame): Seq[String] = df.collect().toSeq.map(_.toString).sorted

  private def withSingleStage[T](enabled: Boolean)(body: => T): T = {
    spark.conf.set(SparkyConf.SingleStageEnabled, enabled.toString)
    try body finally spark.conf.set(SparkyConf.SingleStageEnabled, "true")
  }

  /** Same result with and without the rule; with the rule the action is one job with one stage. */
  private def assertSingleStage(name: String)(query: => DataFrame): Unit = {
    val expected = withSingleStage(enabled = false)(rows(query))
    val (actual, counts) = stats.measure(rows(query))
    assert(actual == expected, s"$name: results differ with SingleStageRule")
    assert(counts.jobs == 1 && counts.stages == 1, s"$name: expected 1 job / 1 stage, got $counts")
  }

  test("profile pins the execution settings the rule relies on") {
    assert(spark.conf.get("spark.sql.shuffle.partitions") == "1")
    assert(spark.conf.get("spark.sql.adaptive.enabled") == "false")
    assert(SparkyExtensions.isInstalled(spark) && SparkyProfiles.patchedEngine().isActiveIn(spark))
  }

  test("aggregation") {
    assertSingleStage("groupBy")(readings.groupBy("device").agg(count(lit(1)).as("n"), sum("value").as("s")))
  }

  test("join and aggregation") {
    assertSingleStage("join") {
      readings.join(devices, Seq("device"), "left").groupBy("site").agg(avg("value").as("avg"))
    }
  }

  test("all equi-join types") {
    Seq("inner", "left", "right", "full", "left_semi", "left_anti").foreach { jt =>
      assertSingleStage(s"join $jt")(readings.join(devices, Seq("device"), jt))
    }
  }

  test("global sort keeps its order") {
    val (sorted, counts) = stats.measure(readings.orderBy(col("value").desc).select("seq").collect().map(_.getInt(0)))
    assert(sorted.toSeq == (1 to 40).reverse)
    assert(counts.jobs == 1 && counts.stages == 1, counts.toString)
  }

  test("window aggregates (wrong in the tiny interpreter) match stock Spark") {
    val w = Window.partitionBy("device").orderBy("seq").rowsBetween(-1, 1)
    assertSingleStage("window") {
      readings.select(col("device"), col("seq"), sum("value").over(w).as("s"), row_number().over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)).as("rn"))
    }
    val running = readings.where(col("device") === "d1")
      .select(col("seq"), sum("seq").over(Window.partitionBy("device").orderBy("seq")).as("running"))
      .orderBy("seq").collect().map(r => (r.getInt(0), r.getLong(1))).toSeq
    val seqs = (1 to 40).filter(_ % 7 == 1)
    assert(running == seqs.zip(seqs.scanLeft(0L)(_ + _).tail))
  }

  test("distinct, union and limits") {
    assertSingleStage("distinct")(readings.select("device").distinct())
    assertSingleStage("union")(readings.select("device").union(devices.select("device")).groupBy("device").count())
    val (top, counts) = stats.measure(readings.orderBy(col("seq")).limit(3).collect().map(_.getInt(1)).toSeq)
    assert(top == Seq(1, 2, 3))
    assert(counts.jobs == 1 && counts.stages == 1, counts.toString)
    val (limited, c2) = stats.measure(readings.limit(5).collect())
    assert(limited.length == 5)
    assert(c2.stages == c2.jobs, c2.toString) // no hidden shuffle under CollectLimit
  }

  test("subqueries") {
    readings.createOrReplaceTempView("readings")
    devices.createOrReplaceTempView("devices")
    val q = "select device, value from readings where value > (select avg(value) from readings) " +
      "and device in (select device from devices where site = 'site-0')"
    val expected = withSingleStage(enabled = false)(rows(spark.sql(q)))
    assert(rows(spark.sql(q)) == expected)
  }

  test("aggregate over a union of joins (partitioning preserved through the union) is repaired") {
    val guardBefore = SparkyGuard.eventCount
    val joined = readings.join(devices, Seq("device")).select("device", "site")
    assertSingleStage("except all")(joined.exceptAll(joined.where(col("site") === "site-0")))
    assertSingleStage("intersect all")(joined.intersectAll(joined))
    assert(SparkyGuard.eventCount == guardBefore, SparkyGuard.recentEvents.mkString("\n"))
  }

  test("repartition(n) with n > 1 keeps its shuffle") {
    val (n, counts) = stats.measure(readings.repartition(3).rdd.getNumPartitions)
    assert(n == 3)
    val (cnt, c2) = stats.measure(readings.repartition(3, col("device")).groupBy("device").count().collect().length)
    assert(cnt == 7)
    assert(c2.stages == 2, s"the n=3 shuffle must stay: $c2")
    assert(counts.jobs == 0)
  }

  test("without the rule the same query needs a shuffle stage") {
    val (_, counts) = withSingleStage(enabled = false)(stats.measure(rows(readings.groupBy("device").count())))
    assert(counts.stages == 2, counts.toString)
  }

  test("explain shows Coalesce instead of Exchange") {
    val plan = readings.groupBy("device").count().queryExecution.executedPlan.treeString
    assert(plan.contains("Coalesce 1"), plan)
    assert(!plan.contains("Exchange"), plan)
  }

  test("results are typed rows identical to stock for nulls and NaN keys") {
    val s = spark
    import s.implicits._
    val left = Seq[(java.lang.Double, String)]((Double.NaN, "a"), (null, "b"), (1.0, "c")).toDF("k", "l")
    val right = Seq[(java.lang.Double, String)]((Double.NaN, "x"), (null, "y"), (1.0, "z")).toDF("k", "r")
    val expected = Seq(Row(Double.NaN, "a", "x"), Row(1.0, "c", "z")).map(_.toString).sorted
    assert(rows(left.join(right, "k").select("k", "l", "r")) == expected)
  }

  test("misconfiguration (shuffle partitions != 1) is reported, and fails in strict mode") {
    val s = spark
    import s.implicits._
    def df = Seq((1, 1.0), (2, 2.0)).toDF("k", "v").groupBy("k").count()
    spark.conf.set("spark.sql.shuffle.partitions", "3")
    try {
      spark.conf.set(SparkyConf.Strict, "true")
      val e = intercept[IllegalStateException](df.collect())
      assert(e.getMessage.contains("spark.sql.shuffle.partitions=3"), e.getMessage)
      spark.conf.unset(SparkyConf.Strict)

      assert(df.collect().length == 2)
      assert(SparkyGuard.recentEvents.exists(_.contains("the profile's settings are not")), SparkyGuard.recentEvents)
    } finally {
      spark.conf.unset(SparkyConf.Strict)
      spark.conf.set("spark.sql.shuffle.partitions", "1")
    }
  }
}
