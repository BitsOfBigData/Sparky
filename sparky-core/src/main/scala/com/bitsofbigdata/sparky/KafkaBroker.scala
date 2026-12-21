package com.bitsofbigdata.sparky

import scala.annotation.varargs

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRecord, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{Producer, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{Deserializer, Serializer}

/** Managed Kafka clients and topic helpers for a real broker. */
@com.bitsofbigdata.sparky.Experimental
trait KafkaBroker extends AutoCloseable {
  def bootstrapServers: String

  /** Creates a topic (no-op if it exists with the same number of partitions). */
  def createTopic(name: String, partitions: Int): Unit

  /** Creates a topic with topic settings (`message.timestamp.type`). */
  def createTopic(name: String, partitions: Int, configs: java.util.Map[String, String]): Unit

  /** Creates a topic with the broker's `num.partitions`. */
  def createTopic(name: String): Unit

  /** Creates multiple topics in one batch (and on real brokers, waits until partition leaders are ready). */
  @varargs def createTopics(names: String*): Unit

  /** Creates multiple topics with `partitions` each (and on real brokers, waits until leaders are ready). */
  def createTopics(names: java.util.Collection[String], partitions: Int): Unit

  /** Deletes a topic and its records (no-op if it does not exist). */
  def deleteTopic(name: String): Unit

  def topics(): java.util.Set[String]

  /** A producer of raw bytes. */
  def createProducer(): Producer[Array[Byte], Array[Byte]]

  def createProducer[K, V](keySerializer: Serializer[K], valueSerializer: Serializer[V]): Producer[K, V]

  def createProducer[K, V](configs: java.util.Map[String, AnyRef]): Producer[K, V]

  def createProducer[K, V](properties: java.util.Properties): Producer[K, V]

  /** A consumer of raw bytes without a group (use `assign`). */
  def createConsumer(): Consumer[Array[Byte], Array[Byte]]

  /** A consumer of raw bytes in `groupId`. */
  def createConsumer(groupId: String): Consumer[Array[Byte], Array[Byte]]

  def createConsumer[K, V](groupId: String, keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): Consumer[K, V]

  def createConsumer[K, V](configs: java.util.Map[String, AnyRef]): Consumer[K, V]

  def createConsumer[K, V](properties: java.util.Properties): Consumer[K, V]

  /** An `Admin` for this broker. */
  def createAdmin(): Admin

  /** An `Admin` from settings (`bootstrap.servers`, if given, must name this broker). */
  def createAdmin(configs: java.util.Map[String, AnyRef]): Admin

  def createAdmin(properties: java.util.Properties): Admin

  /** Sends a UTF-8 string value (null key) synchronously and returns its metadata. */
  def send(topic: String, value: String): RecordMetadata

  /** Sends a UTF-8 string key and value synchronously and returns its metadata. */
  def send(topic: String, key: String, value: String): RecordMetadata

  /** Sends a UTF-8 string key, value and event timestamp synchronously. */
  def send(topic: String, key: String, value: String, timestamp: Long): RecordMetadata

  /** Sends a UTF-8 string key, value and event timestamp to an explicit partition synchronously. */
  def send(topic: String, partition: Int, key: String, value: String, timestamp: Long): RecordMetadata

  /** Sends raw byte key and value synchronously. */
  def sendBytes(topic: String, key: Array[Byte], value: Array[Byte]): RecordMetadata

  /** Sends multiple string records pipelined (async send, single flush, await all acks). */
  @varargs def sendAll(records: ProducerRecord[String, String]*): java.util.List[RecordMetadata]

  /** Sends multiple string records pipelined (async send, single flush, await all acks). */
  def sendAll(records: java.util.List[ProducerRecord[String, String]]): java.util.List[RecordMetadata]

  /** Sends all key-value entries to `topic` pipelined. */
  def sendAll(topic: String, keyValues: java.util.Map[String, String]): java.util.List[RecordMetadata]

  /** Sends multiple raw byte records pipelined (async send, single flush, await all acks). */
  def sendAllBytes(records: java.util.List[ProducerRecord[Array[Byte], Array[Byte]]]): java.util.List[RecordMetadata]

  /** Sends multiple string records atomically in a single Kafka transaction. */
  @varargs def sendInTransaction(records: ProducerRecord[String, String]*): java.util.List[RecordMetadata]

  /** Sends multiple string records atomically in a single Kafka transaction. */
  def sendInTransaction(records: java.util.List[ProducerRecord[String, String]]): java.util.List[RecordMetadata]

  /**
   * Executes `action` inside an atomic Kafka transaction: commits when `action` returns normally,
   * or aborts if `action` throws or calls [[KafkaTransaction.abort]].
   */
  def inTransaction(action: java.util.function.Consumer[KafkaTransaction]): Unit

  /** Starts a background polling consumer ([[KafkaTap]]) watching `topics` from the beginning (UTF-8 strings). */
  @varargs def watch(topics: String*): KafkaTap[String, String]

  /** Returns a configurable [[KafkaTapBuilder]] decoding keys and values as UTF-8 strings. */
  def watch(): KafkaTapBuilder[String, String]

  /** Returns a configurable [[KafkaTapBuilder]] using custom key and value deserializers. */
  def watch[K, V](keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): KafkaTapBuilder[K, V]

  /**
   * The committed records of `topic` (transactional ones only once committed), ordered by
   * partition and offset, for assertions.
   */
  def records(topic: String): java.util.List[ConsumerRecord[Array[Byte], Array[Byte]]]

  def records[K, V](topic: String, keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): java.util.List[ConsumerRecord[K, V]]

  /** Committed UTF-8 string values of `topic`, ordered by partition and offset. */
  def readStrings(topic: String): java.util.List[String]

  /** Committed records of `topic` decoded as UTF-8 strings (key and value). */
  def readRecords(topic: String): java.util.List[ConsumerRecord[String, String]]

  /** The offsets committed by `groupId`. */
  def committedOffsets(groupId: String): java.util.Map[TopicPartition, OffsetAndMetadata]

  /** Close managed clients and stop the container only if this handle started it. */
  def close(): Unit
}
