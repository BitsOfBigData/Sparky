package com.bitsofbigdata.sparky.testkit

import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{JobCounts, KafkaBroker, Profile, SparkyExtensions}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQuery}

/**
 * Per-test resources handed to a test body by [[SparkyTest.run]] / [[SparkyTestkit.withSparkyTest]]:
 * an isolated `SparkSession`, scoped [[TestPaths]], and an on-demand in-memory [[KafkaBroker]]
 * that is closed automatically when the test finishes (tests that never touch `kafka` do not need
 * `sparky-kafka` on the classpath).
 */
final class SparkyContext private[testkit] (val spark: SparkSession, val paths: SparkyPaths) extends AutoCloseable {
  @volatile private var broker: KafkaBroker = _

  /** A fresh in-memory Kafka stub for this test, created on first access and closed automatically. */
  def kafka: KafkaBroker = synchronized {
    if (broker == null) broker = SparkyExtensions.InMemoryKafka.newBroker()
    broker
  }

  /** Convenience for `paths.newPath(name)`. */
  def newPath(name: String): String = paths.newPath(name)

  /** Convenience for `paths.newTableName(prefix)`. */
  def newTableName(prefix: String): String = paths.newTableName(prefix)

  override def close(): Unit = synchronized {
    if (broker != null) {
      val b = broker
      broker = null
      b.close()
    }
  }
}

/**
 * Framework-agnostic test runner for Sparky (works in ScalaTest, MUnit, specs2, ...):
 * acquires the session, isolates it (using `newSession()` + [[Isolation.Options.Parallel]] when
 * `parallel = true`), hands out scoped [[TestPaths]] and an auto-closing [[KafkaBroker]], and
 * tears everything down in `finally`.
 *
 * {{{
 *   import com.bitsofbigdata.sparky.testkit.SparkyTestkit._
 *
 *   withSparkyTest(parallel = true) { ctx =>
 *     val table = ctx.newPath("orders")
 *     ctx.kafka.send("orders-in", "c1", """{"customer":"c1","amount":120}""")
 *     OrderPipeline.run(ctx.spark, ctx.kafka.bootstrapServers, table, ctx.newPath("checkpoint"))
 *     assertRows(readDelta(ctx.spark, table))(Row("c1", 120))
 *   }
 * }}}
 */
object SparkyTest {

  def run[T](
      profile: Profile = SparkyTestSession.defaultProfile,
      parallel: Boolean = false,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyContext => T): T = {
    val root = SparkyTestSession.getOrCreate(profile, conf)
    val session = if (parallel) root.newSession() else root
    val opts = if (parallel) Isolation.Options.Parallel else Isolation.Options.Default
    val snapshot = Isolation.snapshot(session, opts)
    val ctx = new SparkyContext(session, TestPaths.scoped(prefix))
    var primary: Throwable = null
    try {
      body(ctx)
    } catch {
      case t: Throwable =>
        primary = t
        throw t
    } finally {
      try ctx.close()
      catch {
        case NonFatal(e) => if (primary != null) primary.addSuppressed(e) else primary = e
      }
      try snapshot.restore()
      catch {
        case NonFatal(e) => if (primary != null) primary.addSuppressed(e) else throw e
      }
      if (primary != null) throw primary
    }
  }

  /** Shorthand for `run(profile, parallel = true, conf, prefix)(body)`. */
  def parallel[T](
      profile: Profile = SparkyTestSession.defaultProfile,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyContext => T): T =
    run(profile = profile, parallel = true, conf = conf, prefix = prefix)(body)
}

/**
 * Single-import entry point for Scala tests:
 *
 * {{{
 *   import com.bitsofbigdata.sparky.testkit.SparkyTestkit._
 * }}}
 */
object SparkyTestkit {
  // Context runner
  def withSparkyTest[T](
      profile: Profile = SparkyTestSession.defaultProfile,
      parallel: Boolean = false,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyContext => T): T =
    SparkyTest.run(profile, parallel, conf, prefix)(body)

  def withSparkyTestParallel[T](
      profile: Profile = SparkyTestSession.defaultProfile,
      conf: Map[String, String] = Map.empty,
      prefix: String = "")(body: SparkyContext => T): T =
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
