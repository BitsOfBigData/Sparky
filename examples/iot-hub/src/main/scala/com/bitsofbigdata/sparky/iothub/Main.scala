package com.bitsofbigdata.sparky.iothub

import org.apache.spark.sql.SparkSession

/**
 * Production entry point. Configuration from environment variables:
 * `KAFKA_BOOTSTRAP_SERVERS`, `DEVICES_TOPIC` (devices), `READINGS_TOPIC` (readings),
 * `OUTPUT_TOPIC` (readings-versioned), `IOT_HUB_BASE_PATH`, `IOT_HUB_CHECKPOINT`.
 */
object Main {
  def main(args: Array[String]): Unit = {
    def env(name: String, default: => String): String = sys.env.getOrElse(name, default)
    def required(name: String): String = sys.env.getOrElse(name, sys.error(s"environment variable $name is required"))

    val config = IotHubConfig(
      bootstrapServers = required("KAFKA_BOOTSTRAP_SERVERS"),
      devicesTopic = env("DEVICES_TOPIC", "devices"),
      readingsTopic = env("READINGS_TOPIC", "readings"),
      outputTopic = env("OUTPUT_TOPIC", "readings-versioned"),
      basePath = required("IOT_HUB_BASE_PATH"),
      checkpointPath = required("IOT_HUB_CHECKPOINT"))

    val spark = SparkSession.builder()
      .appName("iot-hub")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
    IotHub.start(spark, config).awaitTermination()
  }
}
