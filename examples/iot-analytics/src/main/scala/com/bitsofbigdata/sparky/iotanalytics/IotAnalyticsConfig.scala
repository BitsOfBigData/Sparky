package com.bitsofbigdata.sparky.iotanalytics

import org.apache.spark.sql.streaming.Trigger

/**
 * @param readingsTopic  input: `{"meterNumber","readingTimestamp","value","unit"}`
 * @param statsTopic     output: one message per meter whose stats changed in a micro-batch
 * @param checkpointPath offsets and the per-meter state
 * @param queryName      the streaming query's name (unique among running queries)
 * @param kafkaOptions   extra options of the Kafka source, e.g. `maxOffsetsPerTrigger`
 */
final case class IotAnalyticsConfig(
    bootstrapServers: String,
    readingsTopic: String,
    statsTopic: String,
    checkpointPath: String,
    queryName: String = "iot-analytics",
    startingOffsets: String = "earliest",
    trigger: Trigger = Trigger.ProcessingTime("10 seconds"),
    kafkaOptions: Map[String, String] = Map.empty)
