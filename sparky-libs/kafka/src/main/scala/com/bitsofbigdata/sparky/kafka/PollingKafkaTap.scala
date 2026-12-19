package com.bitsofbigdata.sparky.kafka

import java.{util => ju}
import java.time.Duration
import java.util.Objects
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Predicate

import scala.collection.mutable.ArrayBuffer
import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{KafkaTap, KafkaTapBuilder}
import org.apache.kafka.clients.consumer.{Consumer, ConsumerConfig, ConsumerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.{InterruptException, WakeupException}
import org.apache.kafka.common.serialization.Deserializer

/**
 * Background polling [[KafkaTap]] backed by any Kafka `Consumer[K, V]` (works identically on both
 * [[InMemoryBroker]] and [[RealKafkaBroker]]). Uses manual `assign` + `partitionsFor` instead of
 * consumer-group `subscribe` so startup avoids group-coordinator rebalance latency.
 */
private[kafka] final class PollingKafkaTap[K, V](
    topics: Seq[String],
    consumer: Consumer[K, V],
    fromBeginning: Boolean,
    pollInterval: Duration,
    onClose: () => Unit) extends KafkaTap[K, V] {

  private val bufferLock = new AnyRef
  private val buffer = ArrayBuffer.empty[ConsumerRecord[K, V]]
  @volatile private var running = true
  @volatile private var closed = false
  @volatile private var fatalError: Throwable = _
  private val readyLatch = new CountDownLatch(1)

  private val thread: Thread = {
    val t = new Thread(() => pollLoop(), s"sparky-kafka-tap-${PollingKafkaTap.nextId.incrementAndGet()}")
    t.setDaemon(true)
    t
  }

  private[kafka] def startAndAwaitReady(timeout: Duration = Duration.ofSeconds(10)): this.type = {
    thread.start()
    if (!readyLatch.await(timeout.toMillis, TimeUnit.MILLISECONDS)) {
      close()
      throw new IllegalStateException(
        s"sparky-kafka: KafkaTap for topics [${topics.mkString(", ")}] did not become ready within $timeout")
    }
    if (fatalError != null) {
      val err = fatalError
      close()
      throw new IllegalStateException(s"sparky-kafka: KafkaTap failed to start: ${err.getMessage}", err)
    }
    this
  }

  private def discoverPartitions(): Set[TopicPartition] =
    topics.flatMap { topic =>
      try {
        val infos = consumer.partitionsFor(topic, Duration.ofSeconds(2))
        if (infos == null) Nil
        else infos.asScala.map(pi => new TopicPartition(topic, pi.partition()))
      } catch {
        case _: WakeupException => throw new WakeupException
        case NonFatal(_)        => Nil
      }
    }.toSet

  private def pollLoop(): Unit = {
    var assigned = Set.empty[TopicPartition]
    var lastDiscoveryNs = 0L
    val discoveryIntervalNs = TimeUnit.MILLISECONDS.toNanos(150L)
    var initialized = false

    try {
      // Initial assignment before signalling readiness so fromLatest() never misses records sent after start().
      assigned = discoverPartitions()
      if (assigned.nonEmpty) {
        val list = assigned.toSeq.asJava
        consumer.assign(list)
        if (fromBeginning) consumer.seekToBeginning(list) else consumer.seekToEnd(list)
        // Force position resolution for seekToEnd before releasing caller
        if (!fromBeginning) list.asScala.foreach(tp => consumer.position(tp))
      }
      lastDiscoveryNs = System.nanoTime()
      initialized = true
      readyLatch.countDown()

      while (running) {
        val now = System.nanoTime()
        if (assigned.isEmpty || (now - lastDiscoveryNs) >= discoveryIntervalNs) {
          val latest = discoverPartitions()
          val added = latest -- assigned
          if (added.nonEmpty || latest != assigned) {
            assigned = latest
            if (assigned.nonEmpty) {
              consumer.assign(assigned.toSeq.asJava)
              if (added.nonEmpty) {
                // Topics/partitions created after start() are always read from offset 0.
                consumer.seekToBeginning(added.toSeq.asJava)
              }
            } else {
              consumer.assign(ju.Collections.emptyList())
            }
          }
          lastDiscoveryNs = now
        }

        if (assigned.isEmpty) {
          Thread.sleep(math.max(5L, math.min(pollInterval.toMillis, 25L)))
        } else {
          val polled = consumer.poll(pollInterval)
          if (!polled.isEmpty) {
            bufferLock.synchronized {
              val it = polled.iterator()
              while (it.hasNext) buffer += it.next()
              bufferLock.notifyAll()
            }
          }
        }
      }
    } catch {
      case _: WakeupException | _: InterruptedException | _: InterruptException if !running => ()
      case t: Throwable =>
        fatalError = t
        if (!initialized) readyLatch.countDown()
        bufferLock.synchronized(bufferLock.notifyAll())
    } finally {
      // Clear interrupt flag before consumer.close() so Kafka's fetcher closes cleanly without InterruptException.
      Thread.interrupted()
      try consumer.close(Duration.ofSeconds(2))
      catch { case NonFatal(_) => () }
    }
  }

  private def checkHealthy(): Unit =
    if (fatalError != null) throw new IllegalStateException("sparky-kafka: KafkaTap polling thread failed", fatalError)

  override def records(): ju.List[ConsumerRecord[K, V]] = bufferLock.synchronized {
    checkHealthy()
    new ju.ArrayList[ConsumerRecord[K, V]](buffer.asJava)
  }

  override def records(topic: String): ju.List[ConsumerRecord[K, V]] = bufferLock.synchronized {
    checkHealthy()
    new ju.ArrayList[ConsumerRecord[K, V]](buffer.filter(_.topic() == topic).asJava)
  }

  override def values(): ju.List[V] = bufferLock.synchronized {
    checkHealthy()
    new ju.ArrayList[V](buffer.map(_.value()).asJava)
  }

  override def values(topic: String): ju.List[V] = bufferLock.synchronized {
    checkHealthy()
    new ju.ArrayList[V](buffer.filter(_.topic() == topic).map(_.value()).asJava)
  }

  override def byKey(key: K): ju.List[ConsumerRecord[K, V]] = bufferLock.synchronized {
    checkHealthy()
    new ju.ArrayList[ConsumerRecord[K, V]](buffer.filter(r => Objects.equals(r.key(), key)).asJava)
  }

  override def where(predicate: Predicate[ConsumerRecord[K, V]]): ju.List[ConsumerRecord[K, V]] = bufferLock.synchronized {
    checkHealthy()
    new ju.ArrayList[ConsumerRecord[K, V]](buffer.filter(predicate.test).asJava)
  }

  override def count(): Int = bufferLock.synchronized {
    checkHealthy()
    buffer.size
  }

  override def count(topic: String): Int = bufferLock.synchronized {
    checkHealthy()
    buffer.count(_.topic() == topic)
  }

  override def awaitCount(expected: Int, timeout: Duration): ju.List[ConsumerRecord[K, V]] = {
    require(expected >= 0, s"expected count must be >= 0, got $expected")
    val deadlineNs = System.nanoTime() + math.max(0L, timeout.toNanos)
    bufferLock.synchronized {
      while (buffer.size < expected) {
        checkHealthy()
        val remainingNs = deadlineNs - System.nanoTime()
        if (remainingNs <= 0L) {
          throw new AssertionError(
            s"sparky-kafka: KafkaTap expected at least $expected record(s) from [${topics.mkString(", ")}] " +
              s"within $timeout, but received ${buffer.size}")
        }
        val waitMs = remainingNs / 1000000L
        val waitNs = (remainingNs % 1000000L).toInt
        bufferLock.wait(waitMs, waitNs)
      }
      new ju.ArrayList[ConsumerRecord[K, V]](buffer.asJava)
    }
  }

  override def awaitFirst(predicate: Predicate[ConsumerRecord[K, V]], timeout: Duration): ConsumerRecord[K, V] = {
    val deadlineNs = System.nanoTime() + math.max(0L, timeout.toNanos)
    bufferLock.synchronized {
      var found = buffer.find(predicate.test)
      while (found.isEmpty) {
        checkHealthy()
        val remainingNs = deadlineNs - System.nanoTime()
        if (remainingNs <= 0L) {
          throw new AssertionError(
            s"sparky-kafka: KafkaTap timed out after $timeout waiting for matching record from " +
              s"[${topics.mkString(", ")}] (buffered ${buffer.size} record(s))")
        }
        val waitMs = remainingNs / 1000000L
        val waitNs = (remainingNs % 1000000L).toInt
        bufferLock.wait(waitMs, waitNs)
        found = buffer.find(predicate.test)
      }
      found.get
    }
  }

  override def awaitNone(quietPeriod: Duration): Unit = {
    val deadlineNs = System.nanoTime() + math.max(0L, quietPeriod.toNanos)
    bufferLock.synchronized {
      while (true) {
        checkHealthy()
        if (buffer.nonEmpty) {
          throw new AssertionError(
            s"sparky-kafka: KafkaTap expected no records from [${topics.mkString(", ")}], " +
              s"but received ${buffer.size} (first: ${buffer.head})")
        }
        val remainingNs = deadlineNs - System.nanoTime()
        if (remainingNs <= 0L) return
        val waitMs = remainingNs / 1000000L
        val waitNs = (remainingNs % 1000000L).toInt
        bufferLock.wait(waitMs, waitNs)
      }
    }
  }

  override def clear(): Unit = bufferLock.synchronized {
    buffer.clear()
  }

  override def drain(): ju.List[ConsumerRecord[K, V]] = bufferLock.synchronized {
    checkHealthy()
    val copy = new ju.ArrayList[ConsumerRecord[K, V]](buffer.asJava)
    buffer.clear()
    copy
  }

  override def close(): Unit = if (!closed) {
    closed = true
    running = false
    try consumer.wakeup()
    catch { case NonFatal(_) => () }
    thread.interrupt()
    try thread.join(3000L)
    catch { case _: InterruptedException => Thread.currentThread().interrupt() }
    onClose()
  }
}

private[kafka] object PollingKafkaTap {
  private val nextId = new AtomicInteger()
}

private[kafka] final class PollingKafkaTapBuilder[K, V](
    keyDeserializer: Deserializer[K],
    valueDeserializer: Deserializer[V],
    consumerFactory: ju.Map[String, AnyRef] => Consumer[K, V],
    registerTap: AutoCloseable => Unit,
    unregisterTap: AutoCloseable => Unit) extends KafkaTapBuilder[K, V] {

  private var topicList: Vector[String] = Vector.empty
  private var beginning: Boolean = true
  private var isolation: String = "read_committed"
  private var pollDur: Duration = Duration.ofMillis(20)
  private var extraConfigs: Map[String, AnyRef] = Map.empty

  override def topics(names: String*): KafkaTapBuilder[K, V] = {
    topicList ++= names.filter(n => n != null && n.nonEmpty)
    this
  }

  override def topics(names: ju.Collection[String]): KafkaTapBuilder[K, V] = {
    topicList ++= names.asScala.filter(n => n != null && n.nonEmpty)
    this
  }

  override def fromBeginning(): KafkaTapBuilder[K, V] = { beginning = true; this }

  override def fromLatest(): KafkaTapBuilder[K, V] = { beginning = false; this }

  override def readCommitted(): KafkaTapBuilder[K, V] = { isolation = "read_committed"; this }

  override def readUncommitted(): KafkaTapBuilder[K, V] = { isolation = "read_uncommitted"; this }

  override def pollInterval(interval: Duration): KafkaTapBuilder[K, V] = {
    require(interval != null && !interval.isNegative && !interval.isZero, "pollInterval must be positive")
    pollDur = interval
    this
  }

  override def config(key: String, value: AnyRef): KafkaTapBuilder[K, V] = {
    extraConfigs += (key -> value)
    this
  }

  override def start(): KafkaTap[K, V] = {
    val distinct = topicList.distinct
    require(distinct.nonEmpty, "sparky-kafka: KafkaTap requires at least one topic (call .topics(...))")
    val props = new ju.HashMap[String, AnyRef]()
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializer)
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer)
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, if (beginning) "earliest" else "latest")
    props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation)
    props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "10")
    extraConfigs.foreach { case (k, v) => props.put(k, v) }
    val consumer = consumerFactory(props)
    var ref: PollingKafkaTap[K, V] = null
    ref = new PollingKafkaTap[K, V](distinct, consumer, beginning, pollDur, () => if (ref != null) unregisterTap(ref))
    registerTap(ref)
    ref.startAndAwaitReady()
  }
}
