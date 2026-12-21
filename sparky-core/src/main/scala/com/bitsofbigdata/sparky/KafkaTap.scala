package com.bitsofbigdata.sparky

import java.time.Duration
import java.util.concurrent.Future
import java.util.function.Predicate

import scala.annotation.varargs

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.{ProducerRecord, RecordMetadata}

/**
 * A background polling Kafka consumer for tests: continuously polls records into an in-memory
 * buffer with low latency (`fetch.max.wait.ms=10`) and provides instant query and event-driven
 * wait methods (no `Thread.sleep`).
 *
 */
@com.bitsofbigdata.sparky.Experimental
trait KafkaTap[K, V] extends AutoCloseable {

  /** All buffered records received so far, in arrival order. */
  def records(): java.util.List[ConsumerRecord[K, V]]

  /** Buffered records from `topic` only. */
  def records(topic: String): java.util.List[ConsumerRecord[K, V]]

  /** Values of all buffered records. */
  def values(): java.util.List[V]

  /** Values of buffered records from `topic`. */
  def values(topic: String): java.util.List[V]

  /** Buffered records whose key equals `key` (null-safe). */
  def byKey(key: K): java.util.List[ConsumerRecord[K, V]]

  /** Buffered records matching `predicate`. */
  def where(predicate: Predicate[ConsumerRecord[K, V]]): java.util.List[ConsumerRecord[K, V]]

  /** Number of buffered records. */
  def count(): Int

  /** Number of buffered records from `topic`. */
  def count(topic: String): Int

  /**
   * Waits until at least `expected` records have been buffered (failing on timeout) and returns
   * all buffered records.
   */
  def awaitCount(expected: Int, timeout: Duration): java.util.List[ConsumerRecord[K, V]]

  /** Alias for [[awaitCount]]: waits until at least `minCount` records are buffered. */
  def awaitAtLeast(minCount: Int, timeout: Duration): java.util.List[ConsumerRecord[K, V]] =
    awaitCount(minCount, timeout)

  /** Waits until a buffered record matches `predicate` (failing on timeout) and returns it. */
  def awaitFirst(predicate: Predicate[ConsumerRecord[K, V]], timeout: Duration): ConsumerRecord[K, V]

  /**
   * Waits for `quietPeriod` and fails with an `AssertionError` if any new record arrives during
   * that window (or if records are already buffered).
   */
  def awaitNone(quietPeriod: Duration): Unit

  /** Clears the in-memory buffer (useful when reusing one tap across multiple test phases). */
  def clear(): Unit

  /** Atomically returns all buffered records and clears the buffer. */
  def drain(): java.util.List[ConsumerRecord[K, V]]

  /** Stops the background poller and closes its underlying consumer. */
  override def close(): Unit
}

/** Configurable builder for a [[KafkaTap]]. */
@com.bitsofbigdata.sparky.Experimental
trait KafkaTapBuilder[K, V] {

  @varargs def topics(names: String*): KafkaTapBuilder[K, V]

  def topics(names: java.util.Collection[String]): KafkaTapBuilder[K, V]

  /** Read from the beginning of every watched topic (default). */
  def fromBeginning(): KafkaTapBuilder[K, V]

  /** Read only records published after [[start]] completes. */
  def fromLatest(): KafkaTapBuilder[K, V]

  /** Set `isolation.level=read_committed` (useful when testing Kafka transactions). */
  def readCommitted(): KafkaTapBuilder[K, V]

  /** Set `isolation.level=read_uncommitted`. */
  def readUncommitted(): KafkaTapBuilder[K, V]

  /** Poll timeout used by the background polling loop (default 20 ms). */
  def pollInterval(interval: Duration): KafkaTapBuilder[K, V]

  /** Extra Kafka consumer configuration (overrides Sparky's fast defaults). */
  def config(key: String, value: AnyRef): KafkaTapBuilder[K, V]

  /** Starts the background consumer and waits until initial assignment is ready. */
  def start(): KafkaTap[K, V]
}

/**
 * Scope passed to [[KafkaBroker.inTransaction]]: records sent here are committed atomically when
 * the callback returns normally, or aborted if it throws or calls [[abort]].
 */
@com.bitsofbigdata.sparky.Experimental
trait KafkaTransaction {

  def send(record: ProducerRecord[String, String]): Future[RecordMetadata]

  def send(topic: String, value: String): Future[RecordMetadata] =
    send(new ProducerRecord[String, String](topic, null, value))

  def send(topic: String, key: String, value: String): Future[RecordMetadata] =
    send(new ProducerRecord[String, String](topic, key, value))

  def sendBytes(record: ProducerRecord[Array[Byte], Array[Byte]]): Future[RecordMetadata]

  /** Marks this transaction to abort instead of committing when the callback returns. */
  def abort(): Unit
}

/** Configurable builder for a pre-tuned Docker Kafka container. */
@com.bitsofbigdata.sparky.Experimental
trait DockerKafkaBuilder {

  /** Mount `tmpfs` on Kafka's KRaft data directory to avoid disk fsync latency (default `true`). */
  def withTmpfs(enabled: Boolean): DockerKafkaBuilder

  /** Size of the `tmpfs` mount (default `"256m"`). */
  def withTmpfsSize(size: String): DockerKafkaBuilder

  /** Adds/overrides an environment variable on the Kafka container. */
  def withEnv(key: String, value: String): DockerKafkaBuilder

  /** Adds/overrides environment variables on the Kafka container. */
  def withEnv(env: java.util.Map[String, String]): DockerKafkaBuilder

  /** Default partition count for auto-created topics and `createTopic(name)` (default `1`). */
  def withPartitions(defaultPartitions: Int): DockerKafkaBuilder

  /** Startup timeout for the Docker container. */
  def withStartupTimeout(timeout: Duration): DockerKafkaBuilder

  /** Starts the container and returns a [[KafkaBroker]] handle that stops the container on `close()`. */
  def start(): KafkaBroker
}

/**
 * Entry point behind [[SparkyExtensions.dockerKafka]]: pre-tuned real Kafka for tests (Docker via
 * Testcontainers, or [[connect]] to an already-running broker), returning a [[KafkaBroker]].
 */
@com.bitsofbigdata.sparky.Experimental
trait SparkyDockerKafka {

  /** Starts a pre-tuned Docker Kafka container with [[KafkaImage.DEFAULT]] (`apache/kafka-native:4.0.0`). */
  def start(): KafkaBroker = start(KafkaImage.DEFAULT)

  /** Starts a pre-tuned Docker Kafka container with `image`. */
  def start(image: KafkaImage): KafkaBroker = container(image).start()

  /** Starts a pre-tuned Docker Kafka container with a custom Docker image string. */
  def start(image: String): KafkaBroker = container(KafkaImage.of(image)).start()

  /** Configurable builder for a pre-tuned Docker Kafka container ([[KafkaImage.DEFAULT]]). */
  def container(): DockerKafkaBuilder = container(KafkaImage.DEFAULT)

  /** Configurable builder for a pre-tuned Docker Kafka container with `image`. */
  def container(image: KafkaImage): DockerKafkaBuilder

  /** Configurable builder for a pre-tuned Docker Kafka container with a custom Docker image string. */
  def container(image: String): DockerKafkaBuilder = container(KafkaImage.of(image))

  /**
   * Wraps an already-running Kafka broker (`bootstrapServers`) with Sparky's tuned reusable clients,
   * topic readiness checks, batched/transactional sends, and [[KafkaTap]] background consumers.
   * Needs no Testcontainers dependency. `close()` closes Sparky's managed clients only.
   */
  def connect(bootstrapServers: String): KafkaBroker
}
