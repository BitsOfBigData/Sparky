package com.bitsofbigdata.sparky.verify.conformance

import com.bitsofbigdata.sparky.verify.conformance.JavaUdfOps.Person
import org.apache.spark.sql.{DataFrame, Dataset, Encoders}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DataTypes
import org.scalatest.BeforeAndAfterAll

case class CompatTagged(id: Long, tag: String)
case class CompatItem(k: Int, v: String)
case class CompatWithArrays(id: Int, tags: Array[String], scores: Array[Int], names: Seq[String])

/** Typed Dataset operations, Scala/Java UDFs and Java typed lambdas (tiny M3 + M3 UDF suites). */
class TypedOpsAndUdfSpec extends DualModeSuite with BeforeAndAfterAll {

  private def orders: DataFrame = spark.read.parquet(workDir.resolve("orders").toString) // (id 0..99, k = id % 3, name)
  private def items: DataFrame = spark.read.parquet(workDir.resolve("items").toString) // (k 0..4, v)

  override def beforeAll(): Unit = {
    val s = spark
    import s.implicits._
    Seq.range(0L, 100L).map(id => (id, (id % 3).toInt, s"name-$id")).toDF("id", "k", "name")
      .repartition(2).write.parquet(workDir.resolve("orders").toString)
    Seq((0, "alpha"), (1, "beta"), (2, "gamma"), (3, "delta"), (4, "epsilon")).toDF("k", "v")
      .write.parquet(workDir.resolve("items").toString)
  }

  // ---- typed Dataset[T] operations

  dualTest("typed map over tuples") {
    val s = spark
    import s.implicits._
    assert(orders.as[(Long, Int, String)].map(_._1).collect().toSeq.sorted == Seq.range(0L, 100L))
  }

  dualTest("typed map producing a new tuple") {
    val s = spark
    import s.implicits._
    val out = orders.as[(Long, Int, String)].map(t => (t._2.toLong, t._3)).collect()
    assert(out.length == 100 && out.map(_._1).sum == (0 until 100).map(i => (i % 3).toLong).sum)
  }

  dualTest("typed filter and flatMap") {
    val s = spark
    import s.implicits._
    val kept = orders.as[(Long, Int, String)].filter(_._2 != 1).collect()
    assert(kept.length == 67 && kept.forall(t => t._2 == 0 || t._2 == 2))
    val doubled = orders.as[(Long, Int, String)].flatMap(t => if (t._2 == 0) Seq(t._3, t._3) else Nil).collect()
    assert(doubled.length == 68)
  }

  dualTest("typed groupByKey + mapGroups") {
    val s = spark
    import s.implicits._
    val out = orders.as[(Long, Int, String)].groupByKey(_._2).mapGroups((k, rows) => (k, rows.map(_._1).sum))
      .collect().sortBy(_._1).toSeq
    assert(out == (0 until 3).map(k => (k, Seq.range(0L, 100L).filter(_ % 3 == k).sum)))
  }

  dualTest("typed ops are one task in nano") {
    val s = spark
    import s.implicits._
    val ds = orders.as[(Long, Int, String)]
    ds.schema
    val out = oneTask(ds.map(_._2 * 2).filter(_ > 2).collect())
    assert(out.length == 33 && out.forall(_ == 4))
  }

  // ---- Scala UDFs

  dualTest("scala udf in select") {
    val f = udf((x: Long) => x * 2)
    assert(spark.range(0, 5).select(f(col("id"))).collect().map(_.getLong(0)).toSeq == Seq(0L, 2L, 4L, 6L, 8L))
  }

  dualTest("scala udf with null input") {
    val s = spark
    import s.implicits._
    val f = udf((s: String) => if (s == null) "NULL" else s.toUpperCase)
    assert(Seq("a", null, "bc").toDF("s").select(f(col("s"))).collect().map(_.getString(0)).toSeq == Seq("A", "NULL", "BC"))
  }

  dualTest("scala udf in filter and grouping") {
    val even = udf((x: Int) => x % 2 == 0)
    assert(items.filter(even(col("k"))).collect().map(_.getInt(0)).toSeq.sorted == Seq(0, 2, 4))
    val parity = udf((x: Int) => x % 2)
    val counts = items.groupBy(parity(col("k")).as("g")).count().collect().map(r => (r.getInt(0), r.getLong(1)))
    assert(counts.sortBy(_._1).toSeq == Seq((0, 3L), (1, 2L)))
  }

  dualTest("scala udf producing and consuming case classes") {
    val tag = udf((x: Long) => CompatTagged(x, "t" + x))
    val tagged = spark.range(0, 3).select(tag(col("id"))).collect().toSeq.map(r => (r.getStruct(0).getLong(0), r.getStruct(0).getString(1)))
    assert(tagged == Seq((0L, "t0"), (1L, "t1"), (2L, "t2")))
    val show = udf((i: CompatItem) => i.v + ":" + i.k)
    val shown = items.select(show(struct(col("k"), col("v")))).collect().map(_.getString(0)).toSet
    assert(shown == Set("alpha:0", "beta:1", "gamma:2", "delta:3", "epsilon:4"))
  }

  dualTest("registered scala udf via SQL") {
    spark.udf.register("compatDouble", udf((x: Long) => x * 2))
    assert(spark.sql("SELECT compatDouble(id) FROM range(0, 4)").collect().map(_.getLong(0)).toSeq == Seq(0L, 2L, 4L, 6L))
  }

  // ---- Java UDFs and Java typed lambdas

  dualTest("java UDF1 and UDF2 via SQL") {
    spark.udf.register("compatJavaAddOne", JavaUdfOps.addOne(), DataTypes.IntegerType)
    assert(spark.sql("SELECT compatJavaAddOne(cast(id AS INT)) FROM range(0, 4)").collect().map(_.getInt(0)).toSeq == Seq(1, 2, 3, 4))
    spark.udf.register("compatJavaJoinLabel", JavaUdfOps.joinLabel(), DataTypes.StringType)
    assert(spark.sql("SELECT compatJavaJoinLabel(id, cast(id AS STRING)) FROM range(0, 3)").collect().map(_.getString(0)).toSeq ==
      Seq("0#0", "1#1", "2#2"))
  }

  dualTest("java lambda typed map, bean encoder") {
    val ds: Dataset[java.lang.Long] = spark.range(0, 5)
    assert(ds.map(JavaUdfOps.longToString(), Encoders.STRING).collect().toSeq == (0 until 5).map(i => s"v-$i"))
    val people = spark.range(0, 3).map(JavaUdfOps.longToPerson("p"), Encoders.bean(classOf[Person]))
    val out = people.select(col("id"), col("name")).orderBy(col("id")).collect().toSeq.map(r => (r.getLong(0), r.getString(1)))
    assert(out == Seq((0L, "p-0"), (1L, "p-1"), (2L, "p-2")))
  }

  dualTest("java lambda typed filter / flatMap / mapPartitions") {
    val s = spark
    import s.implicits._
    val ds: Dataset[java.lang.Long] = spark.range(0, 10)
    assert(ds.filter(JavaUdfOps.even()).collect().map(_.toLong).toSeq == Seq(0L, 2L, 4L, 6L, 8L))
    assert(Seq("a, b", "c").toDS().flatMap(JavaUdfOps.splitCsv(), Encoders.STRING).collect().toSeq == Seq("a", "b", "c"))
    val perPartition = ds.mapPartitions(JavaUdfOps.partitionSum(), Encoders.LONG).collect().map(_.toLong).toSeq
    assert(perPartition.sum == 45L)
    // documented deviation: one partition per scan in nano
    if (isProfile) assert(perPartition == Seq(45L)) else assert(perPartition.size == spark.sparkContext.defaultParallelism)
  }

  dualTest("udf queries are one task in nano") {
    val f = udf((x: Long) => x * 3)
    val out = oneTask(spark.range(0, 100).select(f(col("id"))).collect())
    assert(out.map(_.getLong(0)).sum == 3 * 4950L)
  }

  // ---- decoding of object arrays (interpreted deserializers under factoryMode=NO_CODEGEN)

  dualTest("typed Dataset of a case class with Array fields") {
    val s = spark
    import s.implicits._
    val in = Seq(CompatWithArrays(1, Array("a", "b"), Array(1, 2), Seq("x")), CompatWithArrays(2, Array.empty, Array(3), Nil))
    val out = in.toDS().collect().sortBy(_.id)
    assert(out.map(r => (r.id, r.tags.toSeq, r.scores.toSeq, r.names)).toSeq ==
      in.map(r => (r.id, r.tags.toSeq, r.scores.toSeq, r.names)))
    assert(in.toDS().map(r => r.tags.length).collect().sorted.toSeq == Seq(0, 2))
  }

  dualTest("spark.catalog listings (Dataset[Table] / [Database] / [Column])") {
    val s = spark
    import s.implicits._
    Seq(1).toDF("id").createOrReplaceTempView("compat_listing_view")
    try {
      assert(spark.catalog.listTables().collect().exists(_.name == "compat_listing_view"))
      assert(spark.catalog.listDatabases().collect().exists(_.name == "default"))
      assert(spark.catalog.listColumns("compat_listing_view").collect().map(_.name).toSeq == Seq("id"))
    } finally spark.catalog.dropTempView("compat_listing_view")
  }
}
