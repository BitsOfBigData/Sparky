package org.apache.iceberg.spark.source

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.iceberg.{FileFormat, Schema, StructLike, Table}
import org.apache.iceberg.io.FileWriterFactory
import org.apache.iceberg.types.Types
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write.RowLevelOperation
import org.apache.spark.sql.types.StructType

/**
 * Package-private access into `org.apache.iceberg.spark.source` for Sparky's driver-side Iceberg
 * writer and in-memory DML, without reflection.
 */
private[apache] object SparkyIcebergBridge {

  def isCopyOnWrite(op: RowLevelOperation): Boolean =
    op.isInstanceOf[SparkCopyOnWriteOperation]

  def newParquetWriterFactory(
      table: Table,
      dataSchema: Schema,
      sparkType: StructType,
      writeProperties: Map[String, String]): FileWriterFactory[InternalRow] =
    SparkFileWriterFactory.builderFor(table)
      .dataFileFormat(FileFormat.PARQUET)
      .dataSchema(dataSchema)
      .dataSparkType(sparkType)
      .writeProperties(writeProperties.asJava)
      .build()

  def newRowWrapper(sparkType: StructType, icebergType: Types.StructType): InternalRow => StructLike = {
    val wrapper = new InternalRowWrapper(sparkType, icebergType)
    row => wrapper.wrap(row)
  }
}
