package com.bitsofbigdata.sparky.iothub

import org.apache.spark.sql.{Dataset, Encoders, SparkSession}
import org.apache.spark.sql.streaming.StreamingQuery
import org.slf4j.LoggerFactory

/**
 * The streaming job: two Kafka topics (`devices`, `readings`), each deserialized from JSON by its
 * map function into [[IotMessage]] (Kryo), unioned into one stream; every micro-batch is handled
 * by [[BatchProcessor]] in `foreachBatch`.
 */
object IotHub {

  private val log = LoggerFactory.getLogger("com.bitsofbigdata.sparky.iothub.IotHub")

  def start(spark: SparkSession, config: IotHubConfig, onBatch: BatchReport => Unit = _ => ()): StreamingQuery = {
    Tables.ensure(spark, config)
    val devices  = topic(spark, config, config.devicesTopic).map(MessageParser.parseMeter)
    val readings = topic(spark, config, config.readingsTopic).map(MessageParser.parseReading)

    val processor = new BatchProcessor(config)
    val handle: (Dataset[IotMessage], Long) => Unit = (batch, batchId) => {
      val started = System.nanoTime()
      val report = processor.process(batch, batchId)
      log.info(s"${report.summary} in ${(System.nanoTime() - started) / 1000000} ms")
      onBatch(report)
    }

    log.info(s"starting ${config.appId}: [${config.devicesTopic}, ${config.readingsTopic}] -> ${config.outputTopic}, tables in ${config.basePath}")
    devices.union(readings)
      .writeStream
      .queryName(config.appId)
      .option("checkpointLocation", config.checkpointPath)
      .trigger(config.trigger)
      .foreachBatch(handle)
      .start()
  }

  private def topic(spark: SparkSession, config: IotHubConfig, name: String): Dataset[KafkaRecord] =
    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.bootstrapServers)
      .option("subscribe", name)
      .option("startingOffsets", config.startingOffsets)
      .options(config.kafkaOptions)
      .load()
      .select("topic", "value", "timestamp", "partition", "offset")
      .as(Encoders.product[KafkaRecord])
}
