package com.bitsofbigdata.sparky.testkit

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types.StructType

/**
 * Delta helpers as plain functions (needs delta-spark on the test classpath). New tables go to a
 * fresh path ([[TestPaths.newPath]]) unless you pass one.
 *
 * {{{
 *   import com.bitsofbigdata.sparky.testkit.DeltaTesting._
 *   val path = writeDelta(Seq((1, "a")).toDF("id", "v"))
 *   MyJob.upsert(path, updates)
 *   assert(deltaOperations(spark, path) == Seq("WRITE", "MERGE"))
 * }}}
 */
@com.bitsofbigdata.sparky.Experimental
object DeltaTesting {

  /** Writes `df` as a new Delta table at `path` (default: a fresh one) and returns the path. */
  def writeDelta(df: DataFrame, path: String = TestPaths.newPath("delta"), partitionBy: Seq[String] = Nil): String = {
    df.write.format("delta").partitionBy(partitionBy: _*).save(path)
    path
  }

  /** Appends `df` to an existing Delta table at `path`. */
  def appendDelta(df: DataFrame, path: String): Unit =
    df.write.format("delta").mode("append").save(path)

  /** Creates an empty Delta table with the given schema (DDL) and returns the path. */
  def emptyDeltaTable(
      spark: SparkSession,
      ddl: String,
      path: String = TestPaths.newPath("delta"),
      partitionBy: Seq[String] = Nil): String =
    writeDelta(spark.createDataFrame(spark.sparkContext.emptyRDD[Row], StructType.fromDDL(ddl)), path, partitionBy)

  def readDelta(spark: SparkSession, path: String): DataFrame = spark.read.format("delta").load(path)

  /** The table's latest version. */
  def deltaVersion(spark: SparkSession, path: String): Long =
    DeltaTable.forPath(spark, path).history(1).select("version").head().getLong(0)

  /** Operation names of the table history, oldest first (e.g. `WRITE`, `MERGE`). */
  def deltaOperations(spark: SparkSession, path: String): Seq[String] =
    DeltaTable.forPath(spark, path).history().orderBy("version").select("operation").collect().map(_.getString(0)).toSeq

  /** `operationMetrics` of the latest commit (e.g. `numTargetRowsUpdated`). */
  def lastOperationMetrics(spark: SparkSession, path: String): Map[String, String] =
    DeltaTable.forPath(spark, path).history(1).select("operationMetrics").head().getMap[String, String](0).toMap
}
