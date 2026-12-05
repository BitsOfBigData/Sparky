package com.bitsofbigdata.sparky.iothub

import java.time.{Clock, Duration}

import org.apache.spark.sql.streaming.Trigger

/**
 * @param basePath      Delta tables live under it: `meters`, `readings`, `last_reading`, `rejected`
 * @param appId         identifies this application in Delta's idempotent-write markers (txnAppId)
 * @param clock         `now()` for the history window and the "not in the future" validation
 * @param maxClockSkew  readings up to this far in the future are still accepted
 * @param kafkaOptions  extra options of the Kafka sources, e.g. `kafka.fetch.max.wait.ms`
 * @param errorsTopic   where [[ErrorReporter]] sends records whose typed processing threw
 * @param errorsBootstrapServers the Kafka cluster of the error topic; default `bootstrapServers`
 * @param errorProducer creates the error producer on executors; default a `KafkaProducer` on
 *                      the errors cluster ([[ErrorProducerFactory.kafka]])
 */
final case class IotHubConfig(
    bootstrapServers: String,
    devicesTopic: String,
    readingsTopic: String,
    outputTopic: String,
    basePath: String,
    checkpointPath: String,
    appId: String = "iot-hub",
    startingOffsets: String = "earliest",
    trigger: Trigger = Trigger.ProcessingTime("10 seconds"),
    clock: Clock = Clock.systemUTC(),
    maxClockSkew: Duration = Duration.ofMinutes(5),
    kafkaOptions: Map[String, String] = Map.empty,
    errorsTopic: String = "iot-hub-errors",
    errorsBootstrapServers: Option[String] = None,
    errorProducer: Option[ErrorProducerFactory] = None) {

  def errorsCluster: String = errorsBootstrapServers.getOrElse(bootstrapServers)

  def errorProducerFactory: ErrorProducerFactory = errorProducer.getOrElse(ErrorProducerFactory.kafka(errorsCluster))

  def metersPath: String      = s"$basePath/meters"
  def readingsPath: String    = s"$basePath/readings"
  def lastReadingPath: String = s"$basePath/last_reading"
  def rejectedPath: String    = s"$basePath/rejected"
}
