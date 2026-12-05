package com.bitsofbigdata.sparky.testkit

import com.bitsofbigdata.sparky.testkit.DataFrameAssertions._
import com.bitsofbigdata.sparky.testkit.DeltaTesting._
import com.bitsofbigdata.sparky.testkit.JobAssertions._
import com.bitsofbigdata.sparky.testkit.StreamingTesting._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

/**
 * Typical use of the testkit (the docs examples): code under test lives in `Pipeline`; the suite
 * picks the pieces it wants (shared session, isolation through its own hooks, helpers by import).
 */
class ExamplesSpec extends AnyFunSuite with BeforeAndAfterEach {

  private lazy val spark: SparkSession = SparkyTestSession.getOrCreate()

  private var snapshot: Isolation.Snapshot = _
  override protected def beforeEach(): Unit = snapshot = Isolation.snapshot(spark)
  override protected def afterEach(): Unit = snapshot.restore()

  object Pipeline {
    def latestPerKey(events: DataFrame): DataFrame =
      events.withColumn("rn", row_number().over(org.apache.spark.sql.expressions.Window.partitionBy("k").orderBy(col("ts").desc)))
        .filter(col("rn") === 1).drop("rn")

    def upsert(path: String, updates: DataFrame): Unit =
      io.delta.tables.DeltaTable.forPath(updates.sparkSession, path).as("t")
        .merge(updates.as("s"), "t.k = s.k").whenMatched().updateAll().whenNotMatched().insertAll().execute()
  }

  test("batch transformation, in one stage") {
    import spark.implicits._
    val events = Seq(("a", 1, "x"), ("a", 2, "y"), ("b", 1, "z")).toDF("k", "ts", "v")
    val result = assertSingleStage(spark)(Pipeline.latestPerKey(events).collect())
    assert(result.map(r => r.getString(0) -> r.getString(2)).toMap == Map("a" -> "y", "b" -> "z"))
  }

  test("MERGE into a Delta table") {
    import spark.implicits._
    val path = writeDelta(Seq(("a", 1, "x"), ("b", 1, "y")).toDF("k", "ts", "v"))
    Pipeline.upsert(path, Seq(("b", 2, "y2"), ("c", 1, "z")).toDF("k", "ts", "v"))
    assertRows(readDelta(spark, path))(Row("a", 1, "x"), Row("b", 2, "y2"), Row("c", 1, "z"))
    assert(deltaOperations(spark, path) == Seq("WRITE", "MERGE"))
    assert(lastOperationMetrics(spark, path)("numTargetRowsUpdated") == "1")
    assert(deltaVersion(spark, path) == 1)
  }

  test("catalog Delta table (dropped after the test by the snapshot)") {
    import spark.implicits._
    val name = TestPaths.newTableName("delta")
    Seq(1, 2).toDF("id").write.format("delta").saveAsTable(name)
    spark.sql(s"INSERT INTO $name VALUES (3)")
    assertRows(spark.table(name))(Row(1), Row(2), Row(3))
  }

  test("streaming foreachBatch MERGE, incremental across runs") {
    import spark.implicits._
    val source = writeDelta(Seq(("a", 1, "x")).toDF("k", "ts", "v"))
    val target = emptyDeltaTable(spark, "k STRING, ts INT, v STRING")
    val checkpoint = TestPaths.newPath("checkpoint")
    def run() = runAvailableNow(spark.readStream.format("delta").load(source), checkpoint) {
      _.foreachBatch((batch: DataFrame, _: Long) => Pipeline.upsert(target, Pipeline.latestPerKey(batch)))
    }
    run()
    Seq(("a", 2, "x2"), ("b", 1, "y")).toDF("k", "ts", "v").write.format("delta").mode("append").save(source)
    run()
    assertRows(readDelta(spark, target))(Row("a", 2, "x2"), Row("b", 1, "y"))
  }
}
