package com.bitsofbigdata.sparky.testkit

import com.bitsofbigdata.sparky.testkit.DataFrameAssertions._
import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.funsuite.AnyFunSuite

class DataFrameAssertionsSpec extends AnyFunSuite {

  private lazy val spark: SparkSession = SparkyTestSession.getOrCreate()

  private def failure(body: => Any): String = intercept[AssertionError](body).getMessage

  test("equal data in any order passes; nullability is ignored by default") {
    import spark.implicits._
    val a = Seq((1, "a"), (2, "b"), (2, "b")).toDF("id", "v")
    val b = Seq((2, "b"), (1, "a"), (2, "b")).toDF("id", "v")
    assertDataFrameEquals(a, b)
    assertRows(a)(Row(2, "b"), Row(2, "b"), Row(1, "a"))
    assertSchema(a, "id INT, v STRING")
  }

  test("a mismatch lists missing and unexpected rows, duplicates included") {
    import spark.implicits._
    val msg = failure(assertRows(Seq((1, "a"), (2, "b"), (2, "b")).toDF("id", "v"))(Row(1, "a"), Row(2, "b"), Row(3, "c")))
    assert(msg.contains("missing (expected, not in actual): 1"))
    assert(msg.contains("[3, \"c\"]"))
    assert(msg.contains("unexpected (in actual, not expected): 1"))
    assert(msg.contains("[2, \"b\"]"))
  }

  test("ordered comparison reports the first differing position") {
    import spark.implicits._
    val df = Seq(1, 2, 3).toDF("id").orderBy("id")
    assertRows(df, ignoreOrder = false)(Row(1), Row(2), Row(3))
    assert(failure(assertRows(df, ignoreOrder = false)(Row(1), Row(3), Row(2))).contains("position 1"))
    assert(failure(assertRows(df, ignoreOrder = false)(Row(1), Row(2))).contains("row counts differ"))
  }

  test("schema differences are reported with both schemas") {
    import spark.implicits._
    val msg = failure(assertSchema(Seq(1L).toDF("id"), "id INT"))
    assert(msg.contains("id BIGINT") && msg.contains("id INT"))
    assertDataFrameEquals(Seq(1).toDF("id"), Seq(Option(1)).toDF("id")) // INT NOT NULL vs INT
    assert(failure(assertDataFrameEquals(Seq(1).toDF("id"), Seq(Option(1)).toDF("id"), checkNullability = true))
      .contains("schemas differ"))
  }

  test("values are normalized: NaN, decimals, arrays, maps, structs, binary") {
    val df = spark.sql(
      """SELECT double('NaN') d, CAST(1.50 AS DECIMAL(10, 2)) dec, array(1, 2) arr,
        |       map('b', 2, 'a', 1) m, named_struct('x', 1, 'y', 'z') s, X'0102' bin""".stripMargin)
    assertRows(df)(Row(Double.NaN, BigDecimal("1.5"), Seq(1, 2), Map("a" -> 1, "b" -> 2), Row(1, "z"), Array[Byte](1, 2)))
  }
}
