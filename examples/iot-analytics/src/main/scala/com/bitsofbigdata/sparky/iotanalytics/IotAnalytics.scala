package com.bitsofbigdata.sparky.iotanalytics

import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{GroupStateTimeout, OutputMode, StreamingQuery}
import org.apache.spark.sql.types._

/**
 * The streaming job: readings from Kafka → per-meter statistics kept in Spark's state store
 * (`flatMapGroupsWithState`) → Kafka, one message per meter whose stats changed in a micro-batch
 * (key = meter number, value = [[MeterStats]] as JSON).
 */
object IotAnalytics {

  val ReadingSchema: StructType = StructType(Seq(
    StructField("meterNumber", StringType),
    StructField("readingTimestamp", TimestampType),
    StructField("value", DoubleType),
    StructField("unit", StringType)))

  /** Parsed readings; records that are not JSON or lack the meter, timestamp or value are dropped. */
  def readings(spark: SparkSession, config: IotAnalyticsConfig): Dataset[Reading] = {
    import spark.implicits._
    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.bootstrapServers)
      .option("subscribe", config.readingsTopic)
      .option("startingOffsets", config.startingOffsets)
      .options(config.kafkaOptions)
      .load()
      .select(from_json(col("value").cast(StringType), ReadingSchema).as("r"))
      .select("r.*")
      .where(col("meterNumber").isNotNull && col("readingTimestamp").isNotNull && col("value").isNotNull)
      .as[Reading]
  }

  def stats(readings: Dataset[Reading]): Dataset[MeterStats] = {
    import readings.sparkSession.implicits._
    readings
      .groupByKey(_.meterNumber)
      .flatMapGroupsWithState(OutputMode.Update(), GroupStateTimeout.NoTimeout())(MeterStats.update)
  }

  def start(spark: SparkSession, config: IotAnalyticsConfig): StreamingQuery =
    stats(readings(spark, config))
      .select(col("meterNumber").as("key"), to_json(struct(col("*"))).as("value"))
      .writeStream
      .queryName(config.queryName)
      .format("kafka")
      .option("kafka.bootstrap.servers", config.bootstrapServers)
      .option("topic", config.statsTopic)
      .option("checkpointLocation", config.checkpointPath)
      .outputMode(OutputMode.Update())
      .trigger(config.trigger)
      .start()
}
