package com.bitsofbigdata.sparky.verify.conformance

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.SimpleMode
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll

/** Scans, sorts, aggregates, joins, set operations, generators and subqueries (tiny M0 + M1 suites). */
class RelationalOpsSpec extends DualModeSuite with BeforeAndAfterAll {

  private def ordersPath = workDir.resolve("orders").toString
  private def customersPath = workDir.resolve("customers").toString
  private def numbersPath = workDir.resolve("numbers").toString

  // `def`s: a Dataset caches its physical plan, and each mode must plan its own queries.
  private def orders: DataFrame = spark.read.parquet(ordersPath) // (id 0..199, k = id % 5, v = id * 1.5)
  private def customers: DataFrame = spark.read.parquet(customersPath) // k 0..4 + 99

  override def beforeAll(): Unit = {
    val s = spark
    import s.implicits._
    Seq.range(0L, 200L).map(id => (id, (id % 5).toInt, id * 1.5)).toDF("id", "k", "v")
      .repartition(3).write.parquet(ordersPath)
    Seq((0, "alice"), (1, "bob"), (2, "carol"), (3, "dave"), (4, "eve"), (99, "zoe")).toDF("k", "name")
      .write.parquet(customersPath)
    Seq.range(0L, 1000L).toDF("i").repartition(2).write.parquet(numbersPath)
    orders.createOrReplaceTempView("orders_t1")
    customers.createOrReplaceTempView("customers_t1")
  }

  private def longs(df: DataFrame, c: String): Seq[Long] = df.select(c).collect().map(_.getLong(0)).toSeq

  dualTest("parquet scan with filter/project is a single task in nano") {
    val s = spark
    import s.implicits._
    val df = spark.read.parquet(numbersPath)
    df.schema // schema inference is its own job; not part of the measured action
    val out = oneTask(df.filter($"i" % 2L === 0L).select(($"i" + 1L).as("next")).collect())
    assert(out.map(_.getLong(0)).toSet == Seq.range(0L, 1000L).filter(_ % 2 == 0).map(_ + 1).toSet)
  }

  dualTest("limit returns the requested rows") {
    val out = spark.read.parquet(numbersPath).limit(7).collect()
    assert(out.length == 7 && out.map(_.getLong(0)).distinct.length == 7)
  }

  dualTest("explain shows Coalesce in nano and Exchange in stock") {
    val plan = orders.groupBy("k").count().queryExecution.explainString(SimpleMode)
    if (rewritesPlans) assert(plan.contains("Coalesce 1") && !plan.contains("Exchange"), plan)
    else assert(plan.contains("Exchange"), plan)
  }

  dualTest("sort produces ordered output") {
    assert(longs(orders.orderBy(desc("id")), "id") == Seq.range(0L, 200L).reverse)
    assert(longs(orders.orderBy("id"), "id") == Seq.range(0L, 200L))
  }

  dualTest("sort with limit (TakeOrderedAndProject)") {
    assert(longs(orders.orderBy(desc("id")).limit(3), "id") == Seq(199L, 198L, 197L))
  }

  dualTest("offset skips rows") {
    assert(longs(orders.orderBy("id").offset(197), "id") == Seq(197L, 198L, 199L))
  }

  dualTest("aggregations compute count/sum/min/max/avg") {
    val expected = Seq.range(0L, 200L).groupBy(_ % 5).map { case (k, ids) =>
      val vs = ids.map(_ * 1.5)
      k.toInt -> (ids.size.toLong, vs.sum, vs.min, vs.max, vs.sum / ids.size)
    }.toSeq.sortBy(_._1)
    val out = orders.groupBy("k")
      .agg(count(lit(1)), sum("v"), min("v"), max("v"), avg("v"))
      .collect()
      .map(r => r.getInt(0) -> (r.getLong(1), r.getDouble(2), r.getDouble(3), r.getDouble(4), r.getDouble(5)))
      .toSeq.sortBy(_._1)
    // sums of doubles depend on the order rows are added in (partitioning), so compare with a tolerance
    assert(out.map(o => (o._1, o._2._1, o._2._3, o._2._4)) == expected.map(e => (e._1, e._2._1, e._2._3, e._2._4)))
    out.zip(expected).foreach { case ((_, a), (_, e)) =>
      assert(math.abs(a._2 - e._2) < 1e-9 && math.abs(a._5 - e._5) < 1e-9, s"$a vs $e")
    }
  }

  dualTest("having filters aggregated groups") {
    val s = spark
    import s.implicits._
    assert(orders.groupBy("k").agg(count(lit(1)).as("cnt")).filter($"cnt" > 30).count() == 5)
    assert(orders.groupBy("k").agg(count(lit(1)).as("cnt")).filter($"cnt" > 41).count() == 0)
  }

  dualTest("distinct and countDistinct") {
    assert(orders.select("k").distinct().count() == 5)
    assert(orders.agg(countDistinct("k")).collect().head.getLong(0) == 5)
  }

  dualTest("rollup and cube (Expand)") {
    val rollup = orders.rollup(col("k")).count().collect()
    assert(rollup.length == 6)
    assert(rollup.find(_.isNullAt(0)).map(_.getLong(1)).contains(200L))
    assert(orders.cube(col("k")).count().collect().length == 6)
  }

  dualTest("inner join") {
    val joined = orders.join(customers, Seq("k"))
    assert(joined.count() == 200)
    val names = joined.groupBy("name").count().collect().map(r => r.getString(0) -> r.getLong(1))
    assert(names.length == 5 && names.forall(_._2 == 40), names.toSeq)
  }

  dualTest("outer joins keep unmatched rows") {
    val s = spark
    import s.implicits._
    val left = orders.where($"k" > 3).join(customers, Seq("k"), "left")
    assert(left.count() == 40 && left.filter($"name".isNull).count() == 0)
    val right = orders.join(customers, Seq("k"), "right")
    assert(right.count() == 201)
    assert(right.filter($"name" === "zoe" && $"v".isNull).count() == 1)
    val full = orders.join(customers, Seq("k"), "full")
    assert(full.count() == 201)
    assert(full.filter($"id".isNull && $"name" === "zoe").count() == 1)
  }

  dualTest("semi and anti joins") {
    val s = spark
    import s.implicits._
    assert(orders.where($"k" < 3).join(customers, Seq("k"), "left_semi").count() == 120)
    assert(orders.where($"k" < 3).join(customers, Seq("k"), "left_anti").count() == 0)
  }

  dualTest("non-equi join (nested loop)") {
    assert(spark.sql("SELECT a.name, b.name FROM customers_t1 a JOIN customers_t1 b ON a.k < b.k").count() == 15)
  }

  dualTest("cross join multiplies rows") {
    assert(customers.crossJoin(customers.select("k").limit(4)).count() == 24)
  }

  dualTest("union concatenates and distinct dedupes") {
    assert(orders.union(orders).count() == 400)
    assert(orders.union(orders).select("k").distinct().count() == 5)
  }

  dualTest("explode and posexplode") {
    val s = spark
    import s.implicits._
    val src = Seq((1, Array(10, 20, 30))).toDF("id", "arr")
    val exploded = src.select($"id", explode($"arr").as("x"))
    assert(exploded.count() == 3 && exploded.filter($"x" === 20).count() == 1)
    val pos = src.select(posexplode($"arr").as(Seq("pos", "x"))).collect().map(r => (r.getInt(0), r.getInt(1)))
    assert(pos.sortBy(_._1).toSeq == Seq((0, 10), (1, 20), (2, 30)))
  }

  dualTest("lateral view through SQL") {
    val out = spark.sql("SELECT id, x FROM (SELECT 9 AS id, array(1, 2) AS arr) t LATERAL VIEW explode(arr) e AS x")
      .collect().map(r => (r.getInt(0), r.getInt(1)))
    assert(out.sortBy(_._2).toSeq == Seq((9, 1), (9, 2)))
  }

  dualTest("scalar subquery") {
    val ids = longs(spark.sql("SELECT id FROM orders_t1 WHERE v > (SELECT avg(v) FROM orders_t1)"), "id")
    assert(ids.length == 100 && ids.min == 100L && ids.max == 199L)
  }

  dualTest("in subquery") {
    assert(spark.sql("SELECT id FROM orders_t1 WHERE k IN (SELECT k FROM customers_t1 WHERE k < 3)").count() == 120)
  }

  dualTest("correlated subquery") {
    val out = spark.sql("SELECT id FROM orders_t1 o WHERE v > (SELECT avg(v) FROM orders_t1 o2 WHERE o2.k = o.k)")
    val expected = Seq.range(0L, 200L).count { id =>
      id * 1.5 > Seq.range(0L, 200L).filter(_ % 5 == id % 5).map(_ * 1.5).sum / 40
    }
    assert(out.count() == expected)
  }

  dualTest("exists in the select list") {
    val out = spark.sql(
      "SELECT id, EXISTS(SELECT 1 FROM customers_t1 c WHERE c.k = orders_t1.k) AS present FROM orders_t1")
    assert(out.count() == 200 && out.filter(col("present")).count() == 200)
  }

  dualTest("join + aggregation is one job with one task in nano") {
    val (o, c) = (orders, customers)
    o.schema; c.schema
    val out = oneTask(o.join(c, Seq("k")).groupBy("name").count().collect())
    assert(out.length == 5)
  }

  dualTest("sample without replacement returns a subset") {
    // the sampled rows depend on partitioning (seed per partition), only the bounds are stable
    val n = orders.sample(0.1).count()
    assert(n > 0 && n < 200)
  }

  dualTest("repartition(n) keeps its shuffle, also with plan rewrites", singleStage = false) {
    val o = orders
    o.schema
    val (parts, counts) = stats.measure(o.repartition(3, col("k")).groupBy("k").count().collect().length)
    assert(parts == 5)
    if (rewritesPlans) assert(counts.stages == 2, s"the n=3 shuffle must stay: $counts")
  }
}
