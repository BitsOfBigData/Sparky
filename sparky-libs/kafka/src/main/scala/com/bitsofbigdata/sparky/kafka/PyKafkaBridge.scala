package com.bitsofbigdata.sparky.kafka

import com.bitsofbigdata.sparky.internal.JavaCompat._

/**
 * Py4J-friendly facade for in-memory Kafka brokers (`sparky-pyspark`).
 *
 * Keeps all public method signatures free of `org.apache.kafka.*` types and avoids extending
 * `com.bitsofbigdata.sparky.KafkaBroker` (which lives in `sparky-core` on the AppClassLoader),
 * so Py4J reflection works cleanly when `spark-sql-kafka-0-10` / `kafka-clients` are loaded on
 * Spark's child `MutableURLClassLoader` via `spark.jars.packages`.
 */
object PyKafkaBridge {

  def newBroker(): PyBrokerHandle =
    new PyBrokerHandle(Brokers.newBroker(BrokerSettings.Default))

  def newBroker(configs: java.util.Map[String, String]): PyBrokerHandle =
    new PyBrokerHandle(Brokers.newBroker(BrokerSettings.parse(configs.asScala.toMap)))
}

final class PyBrokerHandle private[kafka] (private val broker: InMemoryBroker) {

  def bootstrapServers(): String = broker.bootstrapServers

  def createTopic(name: String): Unit = broker.createTopic(name)

  def createTopic(name: String, partitions: Int): Unit = broker.createTopic(name, partitions)

  def createTopic(name: String, partitions: Int, configs: java.util.Map[String, String]): Unit =
    broker.createTopic(name, partitions, configs)

  def deleteTopic(name: String): Unit = broker.deleteTopic(name)

  def topics(): java.util.List[String] = broker.topics().asScala.toSeq.sorted.asJava

  def send(topic: String, value: String): Array[Long] = {
    val m = broker.send(topic, value)
    Array(m.partition().toLong, m.offset())
  }

  def sendWithKey(topic: String, key: String, value: String): Array[Long] = {
    val m = broker.send(topic, key, value)
    Array(m.partition().toLong, m.offset())
  }

  def sendWithTimestamp(topic: String, key: String, value: String, timestamp: Long): Array[Long] = {
    val m = broker.send(topic, key, value, timestamp)
    Array(m.partition().toLong, m.offset())
  }

  def sendToPartition(topic: String, partition: Int, key: String, value: String, timestamp: Long): Array[Long] = {
    val m = broker.send(topic, partition, key, value, timestamp)
    Array(m.partition().toLong, m.offset())
  }

  def sendBytes(topic: String, key: Array[Byte], value: Array[Byte]): Array[Long] = {
    val m = broker.sendBytes(topic, key, value)
    Array(m.partition().toLong, m.offset())
  }

  def readStrings(topic: String): java.util.List[String] = broker.readStrings(topic)

  /** Returns each record as `[topic, partition, offset, timestamp, keyOrNull, valueOrNull]`. */
  def readRecordArrays(topic: String): java.util.List[java.util.List[AnyRef]] =
    broker.readRecords(topic).asScala.map { r =>
      val row = new java.util.ArrayList[AnyRef](6)
      row.add(r.topic())
      row.add(Int.box(r.partition()))
      row.add(Long.box(r.offset()))
      row.add(Long.box(r.timestamp()))
      row.add(r.key())
      row.add(r.value())
      row: java.util.List[AnyRef]
    }.asJava

  def reset(): Unit = broker.reset()

  def close(): Unit = broker.close()
}
