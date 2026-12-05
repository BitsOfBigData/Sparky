package com.bitsofbigdata.sparky.iotanalytics

import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName

/**
 * One Kafka broker per test JVM (testcontainers, `apache/kafka-native`), for the "Before Sparky"
 * lines of [[AnalyticsSuite]]. Started only when used.
 */
object KafkaTestCluster {

  lazy val container: KafkaContainer = {
    val c = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.1"))
    c.start()
    c
  }

  def bootstrapServers: String = container.getBootstrapServers
}
