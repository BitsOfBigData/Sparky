package com.bitsofbigdata.sparky.testkit

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType

/**
 * Apache Iceberg helpers as plain functions (needs `iceberg-spark-runtime` on the test classpath).
 * New tables get a fresh name ([[TestPaths.newTableName]]) unless you pass one.
 *
 * {{{
 *   import com.bitsofbigdata.sparky.testkit.IcebergTesting._
 *   val table = writeIceberg(Seq((1, "a")).toDF("id", "v"))
 *   MyJob.upsert(spark, table, updates)
 *   assert(icebergOperations(spark, table) == Seq("append", "overwrite"))
 * }}}
 */
@com.bitsofbigdata.sparky.Experimental
object IcebergTesting {

  /** Creates a new Iceberg table `table` (default: a fresh table name) from `df` and returns the name. */
  def writeIceberg(df: DataFrame, table: String = TestPaths.newTableName("iceberg"), partitionBy: Seq[String] = Nil): String = {
    val w = df.writeTo(table).using("iceberg")
    partitionBy.toList match {
      case Nil => w.create()
      case h :: t => w.partitionedBy(col(h), t.map(col): _*).create()
    }
    table
  }

  /** Java bridge (Spark 3.5's `CreateTableWriter.partitionedBy` lacks `@varargs`). */
  def writeIcebergJava(df: DataFrame, table: String, partitionBy: Array[String]): String =
    try writeIceberg(df, table, Option(partitionBy).map(_.toSeq).getOrElse(Nil))
    catch {
      case e: org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException =>
        throw new IllegalStateException("Iceberg table already exists: " + table, e)
    }

  /** Appends `df` to an existing Iceberg table `table`. */
  def appendIceberg(df: DataFrame, table: String): Unit =
    df.writeTo(table).append()

  /** Creates an empty Iceberg table with the given schema (DDL) and returns the table name. */
  def emptyIcebergTable(
      spark: SparkSession,
      ddl: String,
      table: String = TestPaths.newTableName("iceberg"),
      partitionBy: Seq[String] = Nil): String =
    writeIceberg(spark.createDataFrame(spark.sparkContext.emptyRDD[Row], StructType.fromDDL(ddl)), table, partitionBy)

  def readIceberg(spark: SparkSession, table: String): DataFrame = spark.read.table(table)

  /** Snapshot IDs of `table`, oldest first. */
  def icebergSnapshots(spark: SparkSession, table: String): Seq[Long] = {
    spark.sql(s"REFRESH TABLE $table")
    spark.sql(s"SELECT snapshot_id FROM ${metadataTable(spark, table, "snapshots")} ORDER BY committed_at")
      .collect().map(_.getLong(0)).toSeq
  }

  /** Operation names of `table`'s snapshots, oldest first (e.g. `append`, `overwrite`, `delete`). */
  def icebergOperations(spark: SparkSession, table: String): Seq[String] = {
    spark.sql(s"REFRESH TABLE $table")
    spark.sql(s"SELECT operation FROM ${metadataTable(spark, table, "snapshots")} ORDER BY committed_at")
      .collect().map(_.getString(0)).toSeq
  }

  /** Summary map of the latest snapshot (e.g. `added-records`, `total-records`). */
  def lastSnapshotSummary(spark: SparkSession, table: String): Map[String, String] = {
    spark.sql(s"REFRESH TABLE $table")
    spark.sql(s"SELECT summary FROM ${metadataTable(spark, table, "snapshots")} ORDER BY committed_at DESC LIMIT 1")
      .head().getMap[String, String](0).toMap
  }

  private def metadataTable(spark: SparkSession, table: String, meta: String): String =
    if (table.contains('.')) s"$table.$meta"
    else s"${spark.catalog.currentDatabase}.$table.$meta"
}
