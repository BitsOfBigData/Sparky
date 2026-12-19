package com.bitsofbigdata.sparky.kafka

import java.time.Duration
import java.util.{Optional, OptionalLong}
import java.util.regex.Pattern

import scala.collection.mutable
import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.kafka.clients.consumer._
import org.apache.kafka.common.{IsolationLevel, Metric, MetricName, PartitionInfo, TopicPartition, Uuid}
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.{InterruptException, InvalidGroupIdException, WakeupException}
import org.apache.kafka.common.serialization.Deserializer

/**
 * `Consumer` on the in-memory broker. `poll` returns at once when records are available (all of
 * them up to `max.poll.records`, no fetch delays) and otherwise waits up to its timeout for new
 * ones. Groups as in Kafka: members subscribed with `subscribe` share the partitions (range
 * assignment per topic), rebalancing when members join or leave, with the rebalance listener
 * called in this consumer's `poll`. Offsets: committed per group; without one,
 * `auto.offset.reset` (default `latest`). With `enable.auto.commit` (default true when there is a
 * group), positions are committed at the start of each `poll`, before a rebalance and on `close`.
 */
private[kafka] final class InMemoryConsumer[K, V](
    broker: InMemoryBroker,
    keyDeserializer: Deserializer[K],
    valueDeserializer: Deserializer[V],
    configs: Map[String, AnyRef]) extends Consumer[K, V] {

  private val groupId: Option[String] = Configs.string(configs, "group.id")
  private val clientId: String = Configs.string(configs, "client.id").getOrElse(broker.nextClientId("consumer"))
  private val resetPolicy: String = {
    val v = Configs.string(configs, "auto.offset.reset").getOrElse("latest").toLowerCase(java.util.Locale.ROOT)
    if (!Set("latest", "earliest", "none").contains(v))
      throw new ConfigException(s"auto.offset.reset: '$v' is not supported (latest, earliest, none)")
    v
  }
  private val autoCommit: Boolean =
    groupId.isDefined && Configs.string(configs, "enable.auto.commit").forall(v => Settings.boolean("enable.auto.commit", v))
  private val isolation: IsolationLevel = Configs.string(configs, "isolation.level").map(_.toLowerCase(java.util.Locale.ROOT)) match {
    case None | Some("read_uncommitted") => IsolationLevel.READ_UNCOMMITTED
    case Some("read_committed")          => IsolationLevel.READ_COMMITTED
    case Some(other) =>
      throw new ConfigException(s"isolation.level: '$other' is not supported (read_uncommitted, read_committed)")
  }
  private val maxPollRecords: Int = Configs.string(configs, "max.poll.records").map { v =>
    val n = Settings.int("max.poll.records", v)
    if (n <= 0) throw new ConfigException(s"max.poll.records must be positive, got $n")
    n
  }.getOrElse(500)

  import InMemoryConsumer._

  private var sub: Subscription = NoSubscription
  private var listener: ConsumerRebalanceListener = InMemoryConsumer.NoRebalanceListener
  private var memberId: String = ""
  private var generation: Int = -1
  private var joinedTopics: Set[String] = Set.empty
  private var joinedMetadata: Long = -1L
  private var assigned: Set[TopicPartition] = Set.empty
  private val positions = mutable.Map.empty[TopicPartition, Long]
  private val pausedPartitions = mutable.Set.empty[TopicPartition]
  @volatile private var wakeupRequested = false
  @volatile private var closed = false

  private def ensureOpen(): Unit = if (closed) throw new IllegalStateException("This consumer has already been closed.")

  private def requireGroup(): String = groupId.getOrElse(throw new InvalidGroupIdException(
    "To use the group management or offset commit APIs, you must provide a valid group.id in the consumer configuration."))

  // ---------------------------------------------------------------- subscription

  override def assignment(): java.util.Set[TopicPartition] = broker.synchronized { ensureOpen(); assigned.asJava }

  override def subscription(): java.util.Set[String] = broker.synchronized {
    ensureOpen()
    sub match {
      case Topics(names) => names.asJava
      case Matching(_)   => joinedTopics.asJava
      case _             => java.util.Collections.emptySet()
    }
  }

  override def subscribe(topics: java.util.Collection[String]): Unit = subscribe(topics, InMemoryConsumer.NoRebalanceListener)

  override def subscribe(topics: java.util.Collection[String], callback: ConsumerRebalanceListener): Unit = broker.synchronized {
    ensureOpen()
    if (callback == null) throw new IllegalArgumentException("RebalanceListener cannot be null")
    if (topics.isEmpty) unsubscribe()
    else {
      requireGroup()
      checkNotAssigned()
      topics.forEach(t => Topic.validate(t))
      sub = Topics(topics.asScala.toSet)
      listener = callback
    }
  }

  override def subscribe(pattern: Pattern, callback: ConsumerRebalanceListener): Unit = broker.synchronized {
    ensureOpen()
    if (callback == null) throw new IllegalArgumentException("RebalanceListener cannot be null")
    requireGroup()
    checkNotAssigned()
    sub = Matching(pattern)
    listener = callback
    joinedMetadata = -1L
  }

  override def subscribe(pattern: Pattern): Unit = subscribe(pattern, InMemoryConsumer.NoRebalanceListener)

  override def assign(partitions: java.util.Collection[TopicPartition]): Unit = broker.synchronized {
    ensureOpen()
    if (partitions.isEmpty) unsubscribe()
    else {
      sub match {
        case Topics(_) | Matching(_) =>
          throw new IllegalStateException("Subscription to topics, partitions and pattern are mutually exclusive")
        case _ => ()
      }
      val ps = partitions.asScala.toSet
      positions.keys.filterNot(ps.contains).toList.foreach(positions.remove)
      pausedPartitions.filterNot(ps.contains).toList.foreach(pausedPartitions.remove)
      assigned = ps
      sub = Assigned(ps)
    }
  }

  private def checkNotAssigned(): Unit = sub match {
    case Assigned(_) => throw new IllegalStateException("Subscription to topics, partitions and pattern are mutually exclusive")
    case _           => ()
  }

  override def unsubscribe(): Unit = {
    val (toRevoke, cb) = broker.synchronized {
      ensureOpen()
      val r = detachFromGroup()
      sub = NoSubscription
      assigned = Set.empty
      positions.clear()
      pausedPartitions.clear()
      r
    }
    if (toRevoke.nonEmpty) cb.onPartitionsRevoked(toRevoke.asJava)
  }

  /** Commits and removes this member from the broker group; returns revoked partitions + listener to invoke outside the lock. */
  private def detachFromGroup(): (Set[TopicPartition], ConsumerRebalanceListener) =
    if (memberId.isEmpty) (Set.empty, NoRebalanceListener)
    else {
      val prevAssigned = assigned
      val cb = listener
      try {
        if (prevAssigned.nonEmpty) maybeAutoCommit()
      } finally {
        try broker.leave(groupId.get, memberId)
        catch { case _: IllegalStateException => () } // broker already closed
        memberId = ""
        generation = -1
        joinedTopics = Set.empty
      }
      (prevAssigned, cb)
    }

  /** Joins the group with the current subscription and takes the assignment of the current generation. */
  private def rebalanceIfNeeded(): Unit = {
    val callbacks: Option[(Set[TopicPartition], Set[TopicPartition], ConsumerRebalanceListener)] = broker.synchronized {
      sub match {
        case Topics(_) | Matching(_) =>
          val group = groupId.get
          val topics = sub match {
            case Topics(names) => names
            case Matching(p)   => if (joinedMetadata == broker.metadataVersion) joinedTopics else broker.topicNames.filter(p.matcher(_).matches)
            case _             => Set.empty[String]
          }
          joinedMetadata = broker.metadataVersion
          if (memberId.isEmpty) memberId = broker.nextMemberId(clientId)
          broker.join(group, memberId, topics)
          joinedTopics = topics
          val g = broker.group(group)
          val newAssignment = broker.assignment(group, memberId)
          if (g.generation != generation || newAssignment != assigned) {
            val revoked = assigned -- newAssignment
            if (revoked.nonEmpty) maybeAutoCommit()
            val added = newAssignment -- assigned
            assigned = newAssignment
            positions.keys.filterNot(assigned.contains).toList.foreach(positions.remove)
            pausedPartitions.filterNot(assigned.contains).toList.foreach(pausedPartitions.remove)
            generation = g.generation
            Some((revoked, added, listener))
          } else None
        case _ => None
      }
    }
    callbacks.foreach { case (revoked, added, cb) =>
      if (revoked.nonEmpty) cb.onPartitionsRevoked(revoked.asJava)
      cb.onPartitionsAssigned(added.asJava)
    }
  }

  // ---------------------------------------------------------------- positions

  /** The position of `tp`: as set, else the group's committed offset, else `auto.offset.reset`. */
  private def positionOf(tp: TopicPartition): Long = {
    val log = broker.log(tp)
    val maxValid = log.endFor(isolation)
    def handleOutOfRange(p: Long): Long = {
      if (resetPolicy == "none")
        throw new OffsetOutOfRangeException(
          s"Offset $p of $tp is out of range (valid: [${log.logStart}, $maxValid])",
          Map(tp -> java.lang.Long.valueOf(p)).asJava)
      val r = reset(tp)
      positions(tp) = r
      r
    }
    positions.get(tp) match {
      case Some(p) if p >= log.logStart && p <= maxValid => p
      case Some(p) => handleOutOfRange(p)
      case None =>
        groupId.flatMap(broker.committed(_, tp)).map(_.offset) match {
          case Some(p) if p >= log.logStart && p <= maxValid =>
            positions(tp) = p
            p
          case Some(p) => handleOutOfRange(p)
          case None =>
            val r = reset(tp)
            positions(tp) = r
            r
        }
    }
  }

  private def reset(tp: TopicPartition): Long = {
    val log = broker.log(tp)
    resetPolicy match {
      case "earliest" => log.logStart
      case "latest"   => log.endFor(isolation)
      case _          => throw new NoOffsetForPartitionException(tp)
    }
  }

  private def ensureAssigned(tp: TopicPartition): Unit =
    if (!assigned.contains(tp)) throw new IllegalStateException(s"No current assignment for partition $tp")

  // ---------------------------------------------------------------- poll

  override def poll(timeoutMs: Long): ConsumerRecords[K, V] = poll(Duration.ofMillis(timeoutMs))

  override def poll(timeout: Duration): ConsumerRecords[K, V] = {
    val timeoutMs = math.max(0L, math.min(timeout.toMillis, Long.MaxValue / 2000000L))
    val deadline = System.nanoTime() + timeoutMs * 1000000L
    broker.synchronized {
      ensureOpen()
      if (sub == NoSubscription)
        throw new IllegalStateException("Consumer is not subscribed to any topics or assigned any partitions")
      checkWakeup()
      maybeAutoCommit()
    }
    var result: java.util.Map[TopicPartition, java.util.List[ConsumerRecord[K, V]]] = null
    while (result == null) {
      rebalanceIfNeeded()
      broker.synchronized {
        ensureOpen()
        checkWakeup()
        val fetched = fetch()
        val remainingMs = (deadline - System.nanoTime()) / 1000000L
        if (!fetched.isEmpty || remainingMs <= 0) result = fetched
        else
          try broker.wait(math.min(remainingMs, 100L))
          catch { case e: InterruptedException => throw new InterruptException(e) }
      }
    }
    new ConsumerRecords[K, V](result)
  }

  private def checkWakeup(): Unit = if (wakeupRequested) {
    wakeupRequested = false
    throw new WakeupException
  }

  private def fetch(): java.util.Map[TopicPartition, java.util.List[ConsumerRecord[K, V]]] = {
    val out = new java.util.LinkedHashMap[TopicPartition, java.util.List[ConsumerRecord[K, V]]]()
    var budget = maxPollRecords
    val partitions = assigned.toSeq.filterNot(pausedPartitions.contains).sortBy(tp => (tp.topic, tp.partition))
    partitions.foreach { tp =>
      if (budget > 0 && broker.topic(tp.topic).isDefined) {
        val log = broker.log(tp)
        val limit = log.endFor(isolation)
        var pos = positionOf(tp)
        val records = new java.util.ArrayList[ConsumerRecord[K, V]]()
        val it = log.from(pos)
        var done = false
        while (!done && it.hasNext) {
          val e = it.next()
          if (e.offset >= limit || budget == 0) done = true
          else {
            if (e.visible(isolation)) {
              records.add(InMemoryBroker.toRecord(tp.topic, tp.partition, e, keyDeserializer, valueDeserializer))
              budget -= 1
            }
            pos = e.offset + 1
          }
        }
        positions(tp) = pos
        if (!records.isEmpty) out.put(tp, records)
      }
    }
    out
  }

  // ---------------------------------------------------------------- commits

  private def maybeAutoCommit(): Unit = if (autoCommit && assigned.nonEmpty) commitPositions()

  private def commitPositions(): Unit = {
    val group = requireGroup()
    val offsets = assigned.flatMap(tp => positions.get(tp).map(p => tp -> new OffsetAndMetadata(p))).toMap
    broker.commit(group, offsets)
  }

  override def commitSync(): Unit = broker.synchronized { ensureOpen(); commitPositions() }

  override def commitSync(timeout: Duration): Unit = commitSync()

  override def commitSync(offsets: java.util.Map[TopicPartition, OffsetAndMetadata]): Unit = broker.synchronized {
    ensureOpen()
    broker.commit(requireGroup(), offsets.asScala.toMap)
  }

  override def commitSync(offsets: java.util.Map[TopicPartition, OffsetAndMetadata], timeout: Duration): Unit = commitSync(offsets)

  override def commitAsync(): Unit = commitAsync(null)

  override def commitAsync(callback: OffsetCommitCallback): Unit = {
    val offsets = broker.synchronized {
      ensureOpen()
      assigned.flatMap(tp => positions.get(tp).map(p => tp -> new OffsetAndMetadata(p))).toMap.asJava
    }
    commitAsync(offsets, callback)
  }

  override def commitAsync(offsets: java.util.Map[TopicPartition, OffsetAndMetadata], callback: OffsetCommitCallback): Unit = {
    val error: Exception = try { commitSync(offsets); null } catch { case e: Exception => e }
    if (callback != null) callback.onComplete(offsets, error)
    else if (error != null) throw error
  }

  // ---------------------------------------------------------------- seeking

  override def seek(partition: TopicPartition, offset: Long): Unit = broker.synchronized {
    ensureOpen()
    if (offset < 0) throw new IllegalArgumentException("seek offset must not be a negative number")
    ensureAssigned(partition)
    positions(partition) = offset
  }

  override def seek(partition: TopicPartition, offsetAndMetadata: OffsetAndMetadata): Unit = seek(partition, offsetAndMetadata.offset)

  override def seekToBeginning(partitions: java.util.Collection[TopicPartition]): Unit = broker.synchronized {
    ensureOpen()
    val ps = if (partitions.isEmpty) assigned else partitions.asScala.toSet
    ps.foreach { tp => ensureAssigned(tp); positions(tp) = broker.log(tp).logStart }
  }

  override def seekToEnd(partitions: java.util.Collection[TopicPartition]): Unit = broker.synchronized {
    ensureOpen()
    val ps = if (partitions.isEmpty) assigned else partitions.asScala.toSet
    ps.foreach { tp => ensureAssigned(tp); positions(tp) = broker.log(tp).endFor(isolation) }
  }

  override def position(partition: TopicPartition): Long = broker.synchronized {
    ensureOpen()
    ensureAssigned(partition)
    positionOf(partition)
  }

  override def position(partition: TopicPartition, timeout: Duration): Long = position(partition)

  override def committed(partition: TopicPartition): OffsetAndMetadata = committed(partition, Duration.ZERO)

  override def committed(partition: TopicPartition, timeout: Duration): OffsetAndMetadata =
    committed(java.util.Collections.singleton(partition)).get(partition)

  override def committed(partitions: java.util.Set[TopicPartition]): java.util.Map[TopicPartition, OffsetAndMetadata] =
    committed(partitions, Duration.ZERO)

  override def committed(partitions: java.util.Set[TopicPartition], timeout: Duration): java.util.Map[TopicPartition, OffsetAndMetadata] =
    broker.synchronized {
      ensureOpen()
      val group = requireGroup()
      val m = new java.util.HashMap[TopicPartition, OffsetAndMetadata]()
      partitions.forEach(tp => m.put(tp, broker.committed(group, tp).orNull))
      m
    }

  // ---------------------------------------------------------------- metadata and offsets

  override def partitionsFor(topic: String): java.util.List[PartitionInfo] = { ensureOpen(); broker.partitionInfos(topic) }

  override def partitionsFor(topic: String, timeout: Duration): java.util.List[PartitionInfo] = partitionsFor(topic)

  override def listTopics(): java.util.Map[String, java.util.List[PartitionInfo]] = broker.synchronized {
    ensureOpen()
    broker.topicNames.toSeq.sorted.map(t => t -> broker.partitionInfos(t)).toMap.asJava
  }

  override def listTopics(timeout: Duration): java.util.Map[String, java.util.List[PartitionInfo]] = listTopics()

  override def paused(): java.util.Set[TopicPartition] = broker.synchronized {
    ensureOpen()
    pausedPartitions.toSet.asJava
  }

  override def pause(partitions: java.util.Collection[TopicPartition]): Unit = broker.synchronized {
    ensureOpen()
    partitions.forEach { tp => ensureAssigned(tp); pausedPartitions += tp }
  }

  override def resume(partitions: java.util.Collection[TopicPartition]): Unit = broker.synchronized {
    ensureOpen()
    partitions.forEach { tp => ensureAssigned(tp); pausedPartitions -= tp }
  }

  override def offsetsForTimes(timestampsToSearch: java.util.Map[TopicPartition, java.lang.Long]): java.util.Map[TopicPartition, OffsetAndTimestamp] =
    broker.synchronized {
      ensureOpen()
      val m = new java.util.HashMap[TopicPartition, OffsetAndTimestamp]()
      timestampsToSearch.forEach { (tp, ts) =>
        val log = broker.log(tp)
        val end = log.endFor(isolation)
        val found = log.entries.iterator.takeWhile(_.offset < end).filter(_.visible(isolation)).find(_.timestamp >= ts)
        m.put(tp, found.map(e => new OffsetAndTimestamp(e.offset, e.timestamp)).orNull)
      }
      m
    }

  override def offsetsForTimes(timestampsToSearch: java.util.Map[TopicPartition, java.lang.Long], timeout: Duration): java.util.Map[TopicPartition, OffsetAndTimestamp] =
    offsetsForTimes(timestampsToSearch)

  override def beginningOffsets(partitions: java.util.Collection[TopicPartition]): java.util.Map[TopicPartition, java.lang.Long] =
    broker.synchronized {
      ensureOpen()
      partitions.asScala.map(tp => tp -> java.lang.Long.valueOf(broker.log(tp).logStart)).toMap.asJava
    }

  override def beginningOffsets(partitions: java.util.Collection[TopicPartition], timeout: Duration): java.util.Map[TopicPartition, java.lang.Long] =
    beginningOffsets(partitions)

  override def endOffsets(partitions: java.util.Collection[TopicPartition]): java.util.Map[TopicPartition, java.lang.Long] =
    broker.synchronized {
      ensureOpen()
      partitions.asScala.map(tp => tp -> java.lang.Long.valueOf(broker.log(tp).endFor(isolation))).toMap.asJava
    }

  override def endOffsets(partitions: java.util.Collection[TopicPartition], timeout: Duration): java.util.Map[TopicPartition, java.lang.Long] =
    endOffsets(partitions)

  override def currentLag(topicPartition: TopicPartition): OptionalLong = broker.synchronized {
    ensureOpen()
    ensureAssigned(topicPartition)
    positions.get(topicPartition) match {
      case Some(p) => OptionalLong.of(math.max(0L, broker.log(topicPartition).endFor(isolation) - p))
      case None    => OptionalLong.empty()
    }
  }

  override def groupMetadata(): ConsumerGroupMetadata = broker.synchronized {
    ensureOpen()
    new ConsumerGroupMetadata(requireGroup(), generation, memberId, Optional.empty[String]())
  }

  override def enforceRebalance(): Unit = enforceRebalance(null)

  override def enforceRebalance(reason: String): Unit = broker.synchronized { ensureOpen(); generation = -1 }

  def clientInstanceId(timeout: Duration): Uuid =
    throw new IllegalStateException("Telemetry is not enabled (sparky-kafka in-memory consumer)")

  override def metrics(): java.util.Map[MetricName, _ <: Metric] = java.util.Collections.emptyMap()

  // ---------------------------------------------------------------- lifecycle

  override def wakeup(): Unit = {
    wakeupRequested = true
    broker.changed()
  }

  override def close(): Unit = close(Duration.ZERO)

  override def close(timeout: Duration): Unit = {
    val revokedOpt: Option[(Set[TopicPartition], ConsumerRebalanceListener)] = broker.synchronized {
      if (closed) None
      else {
        try {
          val r = detachFromGroup()
          Some(r)
        } finally {
          closed = true
          keyDeserializer.close()
          valueDeserializer.close()
        }
      }
    }
    revokedOpt.foreach { case (revoked, cb) =>
      if (revoked.nonEmpty) cb.onPartitionsRevoked(revoked.asJava)
    }
  }
}

private[kafka] object InMemoryConsumer {

  private sealed trait Subscription
  private case object NoSubscription extends Subscription
  private final case class Topics(names: Set[String]) extends Subscription
  private final case class Matching(pattern: Pattern) extends Subscription
  private final case class Assigned(partitions: Set[TopicPartition]) extends Subscription
  val NoRebalanceListener: ConsumerRebalanceListener = new ConsumerRebalanceListener {
    override def onPartitionsRevoked(partitions: java.util.Collection[TopicPartition]): Unit = ()
    override def onPartitionsAssigned(partitions: java.util.Collection[TopicPartition]): Unit = ()
  }
}
