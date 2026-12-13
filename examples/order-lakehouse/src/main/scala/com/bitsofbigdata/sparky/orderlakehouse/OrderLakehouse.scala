package com.bitsofbigdata.sparky.orderlakehouse

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Entry point for starting or running one `AvailableNow` pass of the Order Lakehouse stream. */
object OrderLakehouse {

  def start(spark: SparkSession, cfg: OrderLakehouseConfig, trigger: Trigger = Trigger.ProcessingTime("1 second")): StreamingQuery = {
    OrderTables.ensureTables(spark, cfg)
    val reader = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", cfg.bootstrapServers)
      .option("subscribe", s"${cfg.customersTopic},${cfg.ordersTopic}")
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
    cfg.kafkaOptions.foreach { case (k, v) => reader.option(k, v) }

    reader.load()
      .writeStream
      .queryName(cfg.queryName)
      .option("checkpointLocation", cfg.checkpointLocation)
      .trigger(trigger)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        OrderBatchProcessor.processBatch(batch, batchId, cfg)
      }
      .start()
  }

  def runAvailableNow(spark: SparkSession, cfg: OrderLakehouseConfig): Unit = {
    val q = start(spark, cfg, Trigger.AvailableNow())
    q.awaitTermination()
  }
}
