package com.bitsofbigdata.sparky.iothub

import io.delta.tables.DeltaTable
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._

/** Schemas of the hub's Delta tables; created empty on start so the first batch can read and MERGE. */
object Tables {

  val meters: StructType = StructType(Seq(
    StructField("meterNumber", StringType, nullable = false),
    StructField("deviceId", StringType),
    StructField("location", StringType),
    StructField("meterType", StringType),
    StructField("active", BooleanType),
    StructField("updatedAt", TimestampType),
    StructField("ingressTimestamp", TimestampType)))

  /** Every version of every reading (append-only); the current one is the newest `ingressTimestamp`. */
  val readings: StructType = StructType(Seq(
    StructField("meterNumber", StringType, nullable = false),
    StructField("readingTimestamp", TimestampType, nullable = false),
    StructField("value", DoubleType),
    StructField("unit", StringType),
    StructField("ingressTimestamp", TimestampType),
    StructField("version", IntegerType),
    StructField("batchId", LongType)))

  /** The newest reading of every meter. */
  val lastReading: StructType = StructType(Seq(
    StructField("meterNumber", StringType, nullable = false),
    StructField("readingTimestamp", TimestampType),
    StructField("value", DoubleType),
    StructField("unit", StringType),
    StructField("ingressTimestamp", TimestampType),
    StructField("version", IntegerType)))

  /** Messages that could not be deserialized or failed validation. */
  val rejected: StructType = StructType(Seq(
    StructField("topic", StringType),
    StructField("payload", StringType),
    StructField("reason", StringType),
    StructField("ingressTimestamp", TimestampType),
    StructField("batchId", LongType)))

  /** Creates the missing tables; existing ones are recognized by their `_delta_log` (cheaper than loading the table). */
  def ensure(spark: SparkSession, config: IotHubConfig): Unit =
    Seq(config.metersPath -> meters, config.readingsPath -> readings,
      config.lastReadingPath -> lastReading, config.rejectedPath -> rejected).foreach { case (path, schema) =>
      val log = new Path(path, "_delta_log")
      if (!log.getFileSystem(spark.sessionState.newHadoopConf()).exists(log))
        DeltaTable.createIfNotExists(spark).location(path).addColumns(schema).execute()
    }
}
