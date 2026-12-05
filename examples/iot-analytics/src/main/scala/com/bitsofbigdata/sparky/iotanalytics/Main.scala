package com.bitsofbigdata.sparky.iotanalytics

import org.apache.spark.sql.SparkSession

/**
 * Production entry point. Configuration from environment variables: `KAFKA_BOOTSTRAP_SERVERS`,
 * `READINGS_TOPIC` (readings), `STATS_TOPIC` (meter-stats), `IOT_ANALYTICS_CHECKPOINT`.
 */
object Main {
  def main(args: Array[String]): Unit = {
    def env(name: String, default: => String): String = sys.env.getOrElse(name, default)
    def required(name: String): String = sys.env.getOrElse(name, sys.error(s"environment variable $name is required"))

    val config = IotAnalyticsConfig(
      bootstrapServers = required("KAFKA_BOOTSTRAP_SERVERS"),
      readingsTopic = env("READINGS_TOPIC", "readings"),
      statsTopic = env("STATS_TOPIC", "meter-stats"),
      checkpointPath = required("IOT_ANALYTICS_CHECKPOINT"))

    val spark = SparkSession.builder().appName("iot-analytics").getOrCreate()
    IotAnalytics.start(spark, config).awaitTermination()
  }
}
