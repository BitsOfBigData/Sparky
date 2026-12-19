package com.bitsofbigdata.sparky.kafka

import java.time.Duration
import java.util.concurrent.{CompletableFuture, Future}

import scala.collection.mutable
import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.kafka.clients.consumer.{ConsumerGroupMetadata, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{Callback, Producer, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.{KafkaException, Metric, MetricName, PartitionInfo, TopicPartition, Uuid}
import org.apache.kafka.common.errors.ApiException
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.serialization.Serializer

/**
 * `Producer` on the in-memory broker. `send` stores the record before it returns: the future is
 * already completed and the callback has run. Partitions as in Kafka: the record's, else murmur2
 * of the key, else round-robin per producer (deterministic, unlike Kafka's sticky partitioner).
 * Transactions with `transactional.id`: records become visible to `read_committed` consumers on
 * commit; a newer producer with the same id fences this one.
 */
private[kafka] final class InMemoryProducer[K, V](
    broker: InMemoryBroker,
    keySerializer: Serializer[K],
    valueSerializer: Serializer[V],
    configs: Map[String, AnyRef]) extends Producer[K, V] {

  private val transactionalId = Configs.string(configs, "transactional.id")
  Seq("partitioner.class", "interceptor.classes").foreach { k =>
    val present = configs.get(k).exists {
      case null => false
      case c: java.util.Collection[_] => !c.isEmpty
      case s: String => s.trim.nonEmpty
      case _ => true
    }
    if (present)
      throw new UnsupportedOperationException(s"sparky-kafka: producer setting $k is not supported by the in-memory broker")
  }

  private val roundRobin = mutable.Map.empty[String, Int]
  private def nextRoundRobin(topic: String)(n: Int): Int = synchronized {
    val i = roundRobin.getOrElse(topic, -1) + 1
    roundRobin(topic) = i
    i % n
  }

  @volatile private var closed = false
  private var epoch: Int = -1
  private var txn: Txn = _

  private def ensureOpen(): Unit =
    if (closed) throw new IllegalStateException("Cannot perform operation after producer has been closed")

  private def transactional(op: String): String = {
    ensureOpen()
    transactionalId.getOrElse(throw new IllegalStateException(
      s"Transactional method $op invoked on a non-transactional producer (set transactional.id)."))
  }

  private def inTransaction(op: String): Txn = {
    val id = transactional(op)
    if (epoch < 0) throw new IllegalStateException(s"Cannot call $op before initTransactions()")
    broker.checkEpoch(id, epoch)
    if (txn == null) throw new IllegalStateException(s"Cannot call $op without an ongoing transaction (beginTransaction)")
    txn
  }

  override def initTransactions(): Unit = synchronized {
    val id = transactional("initTransactions")
    if (epoch >= 0) throw new IllegalStateException("Cannot call initTransactions() more than once on the same producer")
    epoch = broker.initTransactions(id)
    txn = null
  }

  override def beginTransaction(): Unit = synchronized {
    val id = transactional("beginTransaction")
    if (epoch < 0) throw new IllegalStateException("Cannot call beginTransaction before initTransactions()")
    if (txn != null) throw new IllegalStateException("A transaction is already in progress")
    txn = broker.beginTransaction(id, epoch)
  }

  override def sendOffsetsToTransaction(offsets: java.util.Map[TopicPartition, OffsetAndMetadata], consumerGroupId: String): Unit =
    sendOffsetsToTransaction(offsets, new ConsumerGroupMetadata(consumerGroupId))

  override def sendOffsetsToTransaction(offsets: java.util.Map[TopicPartition, OffsetAndMetadata], groupMetadata: ConsumerGroupMetadata): Unit =
    synchronized {
      val t = inTransaction("sendOffsetsToTransaction")
      broker.addOffsetsToTransaction(transactionalId.get, epoch, t, groupMetadata.groupId(), offsets.asScala.toMap)
    }

  override def commitTransaction(): Unit = synchronized {
    val t = inTransaction("commitTransaction")
    broker.endTransaction(transactionalId.get, epoch, t, commit = true)
    txn = null
  }

  override def abortTransaction(): Unit = synchronized {
    val t = inTransaction("abortTransaction")
    broker.endTransaction(transactionalId.get, epoch, t, commit = false)
    txn = null
  }

  override def send(record: ProducerRecord[K, V]): Future[RecordMetadata] = send(record, null)

  override def send(record: ProducerRecord[K, V], callback: Callback): Future[RecordMetadata] = {
    val result = new CompletableFuture[RecordMetadata]()
    val outcome: Either[ApiException, RecordMetadata] = synchronized {
      ensureOpen()
      val currentTxn = if (transactionalId.isDefined) inTransaction("send") else null
      val headers = record.headers()
      val key = keySerializer.serialize(record.topic(), headers, record.key())
      val value = valueSerializer.serialize(record.topic(), headers, record.value())
      val timestamp: Long = Option(record.timestamp()).map(_.longValue).getOrElse(System.currentTimeMillis())
      val headerArray: Array[Header] = headers.toArray
      try {
        Right(broker.append(record.topic(), Option(record.partition()).map(_.intValue), key, value, timestamp,
          headerArray, currentTxn, nextRoundRobin(record.topic())))
      } catch {
        case e: ApiException => Left(e)
      }
    }
    outcome match {
      case Right(md) =>
        result.complete(md)
        if (callback != null) callback.onCompletion(md, null)
      case Left(e) =>
        result.completeExceptionally(e)
        if (callback != null) callback.onCompletion(null, e)
    }
    result
  }

  override def flush(): Unit = ensureOpen()

  override def partitionsFor(topic: String): java.util.List[PartitionInfo] = {
    ensureOpen()
    broker.topicOrCreate(topic)
    broker.partitionInfos(topic)
  }

  override def metrics(): java.util.Map[MetricName, _ <: Metric] = java.util.Collections.emptyMap()

  def clientInstanceId(timeout: Duration): Uuid =
    throw new IllegalStateException("Telemetry is not enabled (sparky-kafka in-memory producer)")

  override def close(): Unit = close(Duration.ZERO)

  override def close(timeout: Duration): Unit = synchronized {
    if (!closed) {
      closed = true
      if (txn != null && transactionalId.isDefined)
        try broker.endTransaction(transactionalId.get, epoch, txn, commit = false)
        catch { case _: KafkaException => () } // fenced meanwhile: the newer producer aborted it
      txn = null
      keySerializer.close()
      valueSerializer.close()
    }
  }
}
