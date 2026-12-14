package com.bitsofbigdata.sparky

import scala.annotation.varargs

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRecord, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{Producer, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{Deserializer, Serializer}

/**
 * An in-memory Kafka broker for tests: Kafka's own client interfaces (`Producer`, `Consumer`,
 * `Admin`) on one in-JVM store. No network, no polling delay: a record is in the store when `send`
 * returns, and `poll` returns every record available to it on the first call.
 *
 * Every broker has an address, [[bootstrapServers]]. Clients created from settings
 * (`createProducer(props)`, `createConsumer(props)`) find their broker by the `bootstrap.servers`
 * in those settings, as real clients do, so code that only has the settings (e.g. a function
 * Spark runs on an executor of the same JVM) reaches the right broker. Brokers share nothing, so
 * tests running at the same time each use their own.
 *
 * {{{
 *   val kafka = SparkyExtensions.InMemoryKafka.newBroker()     // like starting a Kafka container
 *   val props = new Properties()
 *   props.put("bootstrap.servers", kafka.bootstrapServers)     // "sparkykafka://kafka-1a2b3c4d:9092"
 *   props.put("key.serializer", classOf[StringSerializer].getName)
 *   props.put("value.serializer", classOf[StringSerializer].getName)
 *   val producer = SparkyExtensions.InMemoryKafka.createProducer[String, String](props)
 *   producer.send(new ProducerRecord("orders", "o-1", "{...}"))
 *   kafka.records("orders", new StringDeserializer, new StringDeserializer)
 *   kafka.close()
 * }}}
 *
 * Broker settings, with Kafka's names: `auto.create.topics.enable` (default true), `num.partitions`
 * (default 1), `log.message.timestamp.type` (`CreateTime` or `LogAppendTime`, default CreateTime).
 * Topic settings: `message.timestamp.type`. Other keys fail, so a test cannot rely on behaviour
 * that is not simulated.
 */
trait KafkaBroker extends AutoCloseable {

  /**
   * The broker's address, for `bootstrap.servers`: `sparkykafka://kafka-<id>:9092`, unique in the JVM.
   * The scheme marks it as in-memory: only such addresses reach in-memory brokers (clients from
   * settings, Spark's `format("kafka")`); any other address is a real broker's.
   */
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

  /**
   * A producer from the settings a `KafkaProducer` would get: `key.serializer`, `value.serializer`
   * (class, class name or instance), `transactional.id`, `client.id`; `bootstrap.servers`, if
   * given, must be this broker's address. Other network and tuning settings are ignored.
   */
  def createProducer[K, V](configs: java.util.Map[String, AnyRef]): Producer[K, V]

  def createProducer[K, V](properties: java.util.Properties): Producer[K, V]

  /** A consumer of raw bytes without a group (use `assign`). */
  def createConsumer(): Consumer[Array[Byte], Array[Byte]]

  /** A consumer of raw bytes in `groupId`. */
  def createConsumer(groupId: String): Consumer[Array[Byte], Array[Byte]]

  def createConsumer[K, V](groupId: String, keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): Consumer[K, V]

  /**
   * A consumer from the settings a `KafkaConsumer` would get: `key.deserializer`,
   * `value.deserializer`, `group.id`, `auto.offset.reset` (default `latest`), `enable.auto.commit`
   * (default true with a group), `isolation.level` (default `read_uncommitted`), `max.poll.records`
   * (default 500), `client.id`; `bootstrap.servers`, if given, must be this broker's address.
   * Other network and tuning settings are ignored.
   */
  def createConsumer[K, V](configs: java.util.Map[String, AnyRef]): Consumer[K, V]

  def createConsumer[K, V](properties: java.util.Properties): Consumer[K, V]

  /** An `Admin` for topics, offsets, records and consumer group offsets; other calls are unsupported. */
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

  /** Deletes every topic, record, group offset and transaction. */
  def reset(): Unit

  /**
   * Removes the broker: its address is no longer known and its clients fail. The default broker
   * (`SparkyExtensions.InMemoryKafka` itself) cannot be closed; use [[reset]].
   */
  def close(): Unit
}

/**
 * The entry point behind `SparkyExtensions.InMemoryKafka`. Creates brokers ([[newBroker]]) and
 * clients for any of them: `createProducer(props)` / `createConsumer(props)` pick the broker named
 * by `bootstrap.servers`; an address of no open broker fails (a typo must not create an empty
 * broker that a test then reads "no records" from). Without `bootstrap.servers`, and for the
 * methods without settings, it is itself a broker: the JVM's default one, `sparkykafka://default:9092`.
 */
trait SparkyKafka extends KafkaBroker {

  /** A new broker with default settings, sharing nothing with other brokers. */
  def newBroker(): KafkaBroker

  /** A new broker with broker settings (see [[KafkaBroker]]); unknown keys fail. */
  def newBroker(configs: java.util.Map[String, String]): KafkaBroker

  def newBroker(properties: java.util.Properties): KafkaBroker

  /** The open broker at `bootstrapServers` (the default broker's address included). */
  def broker(bootstrapServers: String): KafkaBroker
}
