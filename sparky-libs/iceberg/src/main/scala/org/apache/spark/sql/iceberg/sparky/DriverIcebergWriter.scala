package org.apache.spark.sql.iceberg.sparky

import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable

import org.apache.iceberg.{DataFile, FileFormat, PartitionKey, Schema, Table}
import org.apache.iceberg.io.OutputFileFactory
import org.apache.iceberg.spark.SparkSchemaUtil
import org.apache.iceberg.spark.source.SparkyIcebergBridge
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow

/**
 * Direct driver-side Iceberg Parquet writer: writes `InternalRow`s via Iceberg's own
 * `SparkFileWriterFactory`, `OutputFileFactory` and `PartitionKey`, producing authentic Iceberg
 * `DataFile`s (with real Iceberg field IDs, partition tuples and metrics) without spawning a Spark
 * write job.
 */
@com.bitsofbigdata.sparky.InternalApi
object DriverIcebergWriter {

  private val taskIds = new AtomicLong(1L)

  def write(
      spark: SparkSession,
      table: Table,
      schema: Schema,
      rows: IndexedSeq[InternalRow]): IndexedSeq[(DataFile, IndexedSeq[InternalRow])] = {
    if (rows.isEmpty) return IndexedSeq.empty

    val sparkType = SparkSchemaUtil.convert(schema)
    val spec = table.spec()
    val writeProps = writeProperties(spark)
    val writerFactory = SparkyIcebergBridge.newParquetWriterFactory(table, schema, sparkType, writeProps)
    val outFactory = OutputFileFactory.builderFor(table, 0, taskIds.getAndIncrement())
      .defaultSpec(spec)
      .operationId(UUID.randomUUID().toString)
      .format(FileFormat.PARQUET)
      .build()

    if (spec.isUnpartitioned) {
      val outFile = outFactory.newOutputFile()
      val writer = writerFactory.newDataWriter(outFile, spec, null)
      try {
        rows.foreach(writer.write)
      } finally {
        writer.close()
      }
      IndexedSeq(writer.toDataFile -> rows)
    } else {
      val wrapRow = SparkyIcebergBridge.newRowWrapper(sparkType, schema.asStruct())
      val keyTemplate = new PartitionKey(spec, schema)
      val grouped = mutable.LinkedHashMap.empty[PartitionKey, mutable.ArrayBuffer[InternalRow]]
      rows.foreach { row =>
        keyTemplate.partition(wrapRow(row))
        grouped.getOrElseUpdate(keyTemplate.copy(), mutable.ArrayBuffer.empty[InternalRow]) += row
      }
      grouped.map { case (partKey, partRows) =>
        val outFile = outFactory.newOutputFile(spec, partKey)
        val writer = writerFactory.newDataWriter(outFile, spec, partKey)
        try {
          partRows.foreach(writer.write)
        } finally {
          writer.close()
        }
        writer.toDataFile -> partRows.toIndexedSeq
      }.toIndexedSeq
    }
  }

  private def writeProperties(spark: SparkSession): Map[String, String] = {
    val conf = spark.sessionState.conf
    val props = mutable.Map.empty[String, String]
    Option(conf.getConfString("spark.sql.iceberg.compression-codec", null))
      .filter(_.nonEmpty)
      .foreach(c => props += ("write.parquet.compression-codec" -> c))
    props.toMap
  }
}
