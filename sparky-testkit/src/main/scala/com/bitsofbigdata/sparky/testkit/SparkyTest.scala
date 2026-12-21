package com.bitsofbigdata.sparky.testkit

import com.bitsofbigdata.sparky.{JobCounts, Profile}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQuery}

/** Compatibility entry point. Every test receives an isolated scope, regardless of scheduling. */
@com.bitsofbigdata.sparky.Experimental
object SparkyTest {
  def run[T](
      profile: Profile = SparkyTestContext.adapterProfile,
      parallel: Boolean = false,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyTestScope => T): T = {
    SparkyTestContext.forTests(profile, conf).run(prefix)(body)
  }

  /** Shorthand for `run(profile, parallel = true, conf, prefix)(body)`. */
  def parallel[T](
      profile: Profile = SparkyTestContext.adapterProfile,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyTestScope => T): T =
    run(profile = profile, parallel = true, conf = conf, prefix = prefix)(body)
}

/**
 * Single-import entry point for Scala tests:
 *
 * {{{
 *   import com.bitsofbigdata.sparky.testkit.SparkyTestkit._
 * }}}
 */
@com.bitsofbigdata.sparky.Experimental
object SparkyTestkit {
  // Context runner
  def withSparkyTest[T](
      profile: Profile = SparkyTestContext.adapterProfile,
      parallel: Boolean = false,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyTestScope => T): T =
    SparkyTest.run(profile, parallel, conf, prefix)(body)

  def withSparkyTestParallel[T](
      profile: Profile = SparkyTestContext.adapterProfile,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyTestScope => T): T =
    SparkyTest.parallel(profile, conf, prefix)(body)

  // DataFrame assertions
  def assertDataFrameEquals(actual: DataFrame, expected: DataFrame, ignoreOrder: Boolean = true, checkNullability: Boolean = false): Unit =
    DataFrameAssertions.assertDataFrameEquals(actual, expected, ignoreOrder, checkNullability)
  def assertRows(df: DataFrame, ignoreOrder: Boolean = true)(expected: Row*): Unit =
    DataFrameAssertions.assertRows(df, ignoreOrder)(expected: _*)
  def assertEmpty(df: DataFrame): Unit = DataFrameAssertions.assertEmpty(df)
  def assertCount(df: DataFrame, expected: Long): Unit = DataFrameAssertions.assertCount(df, expected)
  def assertSchema(df: DataFrame, ddl: String, checkNullability: Boolean = false): Unit =
    DataFrameAssertions.assertSchema(df, ddl, checkNullability)

  // Job assertions
  def withJobCounts[T](spark: SparkSession)(body: => T): (T, JobCounts) = JobAssertions.withJobCounts(spark)(body)
  def assertSingleStage[T](spark: SparkSession)(body: => T): T = JobAssertions.assertSingleStage(spark)(body)
  def assertMaxJobs[T](spark: SparkSession, max: Int)(body: => T): T = JobAssertions.assertMaxJobs(spark, max)(body)

  // Streaming helpers
  def awaitQuery(query: StreamingQuery): StreamingQuery = StreamingTesting.awaitQuery(query)
  def awaitQuery(query: StreamingQuery, timeoutMs: Long): StreamingQuery = StreamingTesting.awaitQuery(query, timeoutMs)
  def runAvailableNow(df: DataFrame, checkpoint: String = TestPaths.newPath("checkpoint"))(
      sink: DataStreamWriter[Row] => DataStreamWriter[Row]): StreamingQuery =
    StreamingTesting.runAvailableNow(df, checkpoint)(sink)

  // Delta helpers (delegated to DeltaTesting so this object loads even without delta-spark)
  def writeDelta(df: DataFrame, path: String = TestPaths.newPath("delta"), partitionBy: Seq[String] = Nil): String =
    DeltaTesting.writeDelta(df, path, partitionBy)
  def appendDelta(df: DataFrame, path: String): Unit = DeltaTesting.appendDelta(df, path)
  def emptyDeltaTable(spark: SparkSession, ddl: String, path: String = TestPaths.newPath("delta"), partitionBy: Seq[String] = Nil): String =
    DeltaTesting.emptyDeltaTable(spark, ddl, path, partitionBy)
  def readDelta(spark: SparkSession, path: String): DataFrame = DeltaTesting.readDelta(spark, path)
  def deltaVersion(spark: SparkSession, path: String): Long = DeltaTesting.deltaVersion(spark, path)
  def deltaOperations(spark: SparkSession, path: String): Seq[String] = DeltaTesting.deltaOperations(spark, path)
  def lastOperationMetrics(spark: SparkSession, path: String): Map[String, String] = DeltaTesting.lastOperationMetrics(spark, path)

  // Iceberg helpers (delegated to IcebergTesting so this object loads even without iceberg-spark-runtime)
  def writeIceberg(df: DataFrame, table: String = TestPaths.newTableName("iceberg"), partitionBy: Seq[String] = Nil): String =
    IcebergTesting.writeIceberg(df, table, partitionBy)
  def appendIceberg(df: DataFrame, table: String): Unit = IcebergTesting.appendIceberg(df, table)
  def emptyIcebergTable(spark: SparkSession, ddl: String, table: String = TestPaths.newTableName("iceberg"), partitionBy: Seq[String] = Nil): String =
    IcebergTesting.emptyIcebergTable(spark, ddl, table, partitionBy)
  def readIceberg(spark: SparkSession, table: String): DataFrame = IcebergTesting.readIceberg(spark, table)
  def icebergSnapshots(spark: SparkSession, table: String): Seq[Long] = IcebergTesting.icebergSnapshots(spark, table)
  def icebergOperations(spark: SparkSession, table: String): Seq[String] = IcebergTesting.icebergOperations(spark, table)
  def lastSnapshotSummary(spark: SparkSession, table: String): Map[String, String] = IcebergTesting.lastSnapshotSummary(spark, table)
}
