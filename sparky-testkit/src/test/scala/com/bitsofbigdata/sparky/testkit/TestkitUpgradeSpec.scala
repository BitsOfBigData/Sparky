package com.bitsofbigdata.sparky.testkit

import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.testkit.SparkyTestkit._
import org.apache.spark.sql.Row
import org.scalatest.funsuite.AnyFunSuite

class TestkitUpgradeSpec extends AnyFunSuite {

  test("withSparkyTest provides isolated session, scoped paths and auto-closing Kafka broker") {
    var brokerAddress = ""
    withSparkyTest(prefix = "orders") { ctx =>
      val table = ctx.newPath("delta")
      assert(table.contains("orders-delta"))

      brokerAddress = ctx.kafka.bootstrapServers
      ctx.kafka.send("in", "k1", "v1")
      assert(ctx.kafka.readStrings("in").asScala.toSeq == Seq("v1"))

      val df = ctx.spark.sql("SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(id, v)")
      writeDelta(df, table)
      appendDelta(ctx.spark.sql("SELECT * FROM VALUES (3, 'c') AS t(id, v)"), table)
      assertCount(readDelta(ctx.spark, table), 3)
      assertEmpty(readDelta(ctx.spark, table).where("id > 99"))
    }
    // Broker created via ctx.kafka must have been closed when withSparkyTest exited.
    intercept[Exception](com.bitsofbigdata.sparky.SparkyExtensions.InMemoryKafka.broker(brokerAddress))
  }

  test("DataFrameDiff normalizes Java List/Map and shows runtime types on numeric mismatch") {
    val spark = SparkyTestSession.getOrCreate()
    val df = spark.sql("SELECT array(1, 2) AS arr, map('k', 5) AS m")
    assertRows(df)(Row(java.util.List.of(1, 2), java.util.Map.of("k", 5)))

    val err = intercept[AssertionError](
      assertRows(spark.sql("SELECT DATE '2026-01-01' AS d"))(Row(java.time.LocalDate.parse("2026-01-01"))))
    assert(err.getMessage.contains("LocalDate") && err.getMessage.contains("Date"), err.getMessage)
  }

  test("Isolation restores currentDatabase, global temp views, and temporary UDFs") {
    val spark = SparkyTestSession.getOrCreate()
    spark.sql("CREATE DATABASE IF NOT EXISTS keep_db")
    spark.sql("USE keep_db")
    try {
      Isolation.isolated(spark) {
        spark.sql("USE default")
        spark.range(2).createOrReplaceGlobalTempView("leaked_global_view")
        spark.udf.register("leaked_udf", (x: Int) => x + 1)
        assert(spark.sql("SELECT leaked_udf(1)").head().getInt(0) == 2)
      }
      assert(spark.catalog.currentDatabase == "keep_db")
      assert(!spark.catalog.tableExists("global_temp.leaked_global_view"))
      intercept[Exception](spark.sql("SELECT leaked_udf(1)").collect())
    } finally {
      spark.sql("USE default")
      spark.sql("DROP DATABASE IF EXISTS keep_db CASCADE")
    }
  }
}
