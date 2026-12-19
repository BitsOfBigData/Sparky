package com.bitsofbigdata.sparky.kafka

import java.{util => ju}
import java.util.UUID
import java.util.concurrent.{CopyOnWriteArrayList, Future}
import java.util.concurrent.atomic.AtomicLong
import java.util.function.{Consumer => JConsumer}

import scala.collection.mutable
import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{KafkaBroker, KafkaTap, KafkaTapBuilder, KafkaTransaction}
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRecord, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{Producer, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.{IsolationLevel, Node, PartitionInfo, TopicPartition, Uuid}
import org.apache.kafka.common.errors.{InvalidPartitionsException, InvalidTopicException, ProducerFencedException, TopicExistsException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.serialization.{ByteArrayDeserializer, ByteArraySerializer, Deserializer, Serializer, StringDeserializer}
import org.apache.kafka.common.utils.Utils

/** A transaction of a transactional producer: its records become visible to read_committed consumers on commit. */
private[kafka] final class Txn(val transactionalId: String) {
  @volatile var state: Txn.State = Txn.Open
  val partitions: mutable.LinkedHashSet[TopicPartition] = mutable.LinkedHashSet.empty
  val offsets: mutable.Map[String, mutable.Map[TopicPartition, OffsetAndMetadata]] = mutable.Map.empty
}

private[kafka] object Txn {
  sealed trait State
  case object Open      extends State
  case object Committed extends State
  case object Aborted   extends State
}

/** One log entry: a record, or a transaction marker (`control`), which takes an offset as in Kafka. */
private[kafka] final case class Entry(
    offset: Long,
    timestamp: Long,
    key: Array[Byte],
    value: Array[Byte],
    headers: Array[Header],
    txn: Txn,
    control: Boolean,
    timestampType: TimestampType) {

  def visible(isolation: IsolationLevel): Boolean =
    !control && (isolation == IsolationLevel.READ_UNCOMMITTED || txn == null || txn.state == Txn.Committed)
}

/** @param timestampType the topic's: `LOG_APPEND_TIME` replaces the producer's timestamp with the append time. */
private[kafka] final class PartitionLog(timestampType: TimestampType) {
  val entries: mutable.ArrayBuffer[Entry] = mutable.ArrayBuffer.empty
  var logStart: Long = 0L
  var end: Long = 0L

  /** Last stable offset: the first offset of a still open transaction, else the end. */
  def lastStable: Long = entries.find(e => e.txn != null && e.txn.state == Txn.Open).map(_.offset).getOrElse(end)

  def endFor(isolation: IsolationLevel): Long = if (isolation == IsolationLevel.READ_COMMITTED) lastStable else end

  def append(timestamp: Long, key: Array[Byte], value: Array[Byte], headers: Array[Header], txn: Txn, control: Boolean): Entry = {
    val ts = if (timestampType == TimestampType.LOG_APPEND_TIME) System.currentTimeMillis() else timestamp
    val e = Entry(end, ts, key, value, headers, txn, control, timestampType)
    entries += e
    end += 1
    e
  }

  /** Entries from `offset` on (O(1) indexed lookup: offsets are contiguous from `logStart`). */
  def from(offset: Long): Iterator[Entry] = {
    if (offset >= end) Iterator.empty
    else {
      val clamped = math.max(offset, logStart)
      val i = (clamped - logStart).toInt
      entries.iterator.slice(i, entries.size)
    }
  }
}

private[kafka] final class Topic(val name: String, val id: Uuid, partitionCount: Int, val timestampType: TimestampType) {
  val partitions: Vector[PartitionLog] = Vector.fill(partitionCount)(new PartitionLog(timestampType))
}

/** A consumer group: committed offsets and the members subscribed through `subscribe`. */
private[kafka] final class Group(val id: String) {
  val offsets: mutable.Map[TopicPartition, OffsetAndMetadata] = mutable.Map.empty
  /** memberId -> subscribed topics; member ids sort in join order. */
  val members: mutable.TreeMap[String, Set[String]] = mutable.TreeMap.empty
  var generation: Int = 0
}

/**
 * The store: topics with partitions and offsets, consumer group offsets and membership,
 * transactions. Every access holds this object's lock; `poll` waits on it for new records.
 *
 * @param host the broker's name; its address is `sparkykafka://host:9092` ([[Brokers]] maps addresses to brokers)
 */
private[kafka] class InMemoryBroker(host: String, val settings: BrokerSettings) extends KafkaBroker {

  val node: Node = new Node(0, host, InMemoryBroker.Port)

  val bootstrapServers: String = s"${InMemoryBroker.Scheme}$host:${InMemoryBroker.Port}"

  @volatile private var closed = false
  private val activeTaps = new CopyOnWriteArrayList[AutoCloseable]()

  def checkOpen(): Unit =
    if (closed) throw new IllegalStateException(s"sparky-kafka: the in-memory broker $bootstrapServers was closed")

  private val topicsByName = mutable.TreeMap.empty[String, Topic]
  private val groups = mutable.Map.empty[String, Group]
  /** transactional.id -> (epoch, open transaction) */
  private val transactions = mutable.Map.empty[String, (Int, Option[Txn])]
  private val memberCounter = new AtomicLong()
  private val clientCounter = new AtomicLong()
  /** Bumped when topics are created or deleted (pattern subscriptions re-resolve). */
  @volatile var metadataVersion: Long = 0L

  def nextClientId(kind: String): String = s"$kind-${clientCounter.incrementAndGet()}"

  def nextMemberId(clientId: String): String = f"$clientId-${memberCounter.incrementAndGet()}%08d"

  /** Wakes consumers waiting in `poll`. */
  def changed(): Unit = synchronized(notifyAll())

  // ---------------------------------------------------------------- topics

  def createTopic(name: String, partitions: Int): Unit = createTopic(name, partitions, java.util.Collections.emptyMap[String, String]())

  def createTopic(name: String, partitions: Int, configs: java.util.Map[String, String]): Unit = synchronized {
    checkOpen()
    val topicSettings = TopicSettings.parse(configs.asScala.toMap)
    topicsByName.get(name) match {
      case Some(t) if t.partitions.size == partitions => ()
      case Some(t) => throw new TopicExistsException(s"Topic '$name' already exists with ${t.partitions.size} partitions.")
      case None    => newTopic(name, partitions, topicSettings)
    }
  }

  def createTopic(name: String): Unit = createTopic(name, settings.numPartitions)

  def createTopics(names: String*): Unit = createTopics(names.asJava, settings.numPartitions)

  def createTopics(names: ju.Collection[String], partitions: Int): Unit = synchronized {
    checkOpen()
    names.asScala.filter(n => n != null && n.nonEmpty).foreach(createTopic(_, partitions))
  }

  /** Creates the topic; fails if it exists (Admin semantics). */
  def newTopic(name: String, partitions: Int, topicSettings: TopicSettings = TopicSettings.Default): Topic = synchronized {
    checkOpen()
    Topic.validate(name)
    if (partitions < 1) throw new InvalidPartitionsException(s"Number of partitions must be at least 1, got $partitions")
    if (topicsByName.contains(name)) throw new TopicExistsException(s"Topic '$name' already exists.")
    val t = new Topic(name, Uuid.randomUuid(), partitions, topicSettings.timestampType.getOrElse(settings.timestampType))
    topicsByName(name) = t
    metadataVersion += 1
    notifyAll()
    t
  }

  def deleteTopic(name: String): Unit = synchronized {
    checkOpen()
    if (topicsByName.remove(name).isDefined) {
      groups.values.foreach(g => g.offsets.keys.filter(_.topic == name).toList.foreach(g.offsets.remove))
      metadataVersion += 1
      notifyAll()
    }
  }

  def topics(): java.util.Set[String] = synchronized {
    checkOpen()
    new java.util.TreeSet[String](topicsByName.keySet.asJava)
  }

  def topicNames: Set[String] = synchronized(topicsByName.keySet.toSet)

  def topic(name: String): Option[Topic] = synchronized(topicsByName.get(name))

  def topicById(id: Uuid): Option[Topic] = synchronized(topicsByName.values.find(_.id == id))

  /** The topic, created with `num.partitions` if missing and `auto.create.topics.enable`. */
  def topicOrCreate(name: String): Topic = synchronized {
    checkOpen()
    topicsByName.getOrElse(name, {
      if (!settings.autoCreateTopics) throw new UnknownTopicOrPartitionException(
        s"Topic $name does not exist on $bootstrapServers (auto.create.topics.enable=false)")
      newTopic(name, settings.numPartitions)
    })
  }

  def log(tp: TopicPartition): PartitionLog = synchronized {
    checkOpen()
    val t = topicsByName.getOrElse(tp.topic, throw new UnknownTopicOrPartitionException(s"Topic ${tp.topic} does not exist"))
    if (tp.partition < 0 || tp.partition >= t.partitions.size)
      throw new UnknownTopicOrPartitionException(s"Partition $tp does not exist")
    t.partitions(tp.partition)
  }

  def partitionInfos(topic: String): java.util.List[PartitionInfo] = synchronized {
    checkOpen()
    topicsByName.get(topic) match {
      case Some(t) => t.partitions.indices.map(p => new PartitionInfo(topic, p, node, Array(node), Array(node))).asJava
      case None    => java.util.Collections.emptyList()
    }
  }

  def topicPartitions(topic: String): Seq[TopicPartition] = synchronized {
    topicsByName.get(topic).toSeq.flatMap(t => t.partitions.indices.map(new TopicPartition(topic, _)))
  }

  // ---------------------------------------------------------------- producing

  /** Appends one record; partition from the record, the key (murmur2, as Kafka) or `roundRobin`. */
  def append(
      topicName: String,
      partition: Option[Int],
      key: Array[Byte],
      value: Array[Byte],
      timestamp: Long,
      headers: Array[Header],
      txn: Txn,
      roundRobin: Int => Int): RecordMetadata = synchronized {
    val t = topicOrCreate(topicName)
    val n = t.partitions.size
    val p = partition match {
      case Some(p) =>
        if (p < 0 || p >= n) throw new IllegalArgumentException(
          s"Invalid partition given with record: $p is not in the range [0...$n).")
        p
      case None if key != null => Utils.toPositive(Utils.murmur2(key)) % n
      case None                => roundRobin(n)
    }
    val tp = new TopicPartition(topicName, p)
    val keyCopy = if (key == null) null else key.clone()
    val valueCopy = if (value == null) null else value.clone()
    val e = t.partitions(p).append(timestamp, keyCopy, valueCopy, headers, txn, control = false)
    val stored = e.timestamp
    if (txn != null) txn.partitions += tp
    notifyAll()
    new RecordMetadata(tp, e.offset, 0, stored,
      if (key == null) -1 else key.length, if (value == null) -1 else value.length)
  }

  // ---------------------------------------------------------------- transactions

  /** Registers a transactional producer; an older producer with the same id is fenced, its open transaction aborted. */
  def initTransactions(transactionalId: String): Int = synchronized {
    checkOpen()
    val (epoch, open) = transactions.getOrElse(transactionalId, (-1, None))
    open.foreach(endTransaction(_, commit = false))
    transactions(transactionalId) = (epoch + 1, None)
    epoch + 1
  }

  def checkEpoch(transactionalId: String, epoch: Int): Unit = synchronized {
    checkOpen()
    if (!transactions.get(transactionalId).exists(_._1 == epoch))
      throw new ProducerFencedException(
        s"There is a newer producer with the same transactional.id '$transactionalId' which fences the current one.")
  }

  def beginTransaction(transactionalId: String, epoch: Int): Txn = synchronized {
    checkEpoch(transactionalId, epoch)
    val txn = new Txn(transactionalId)
    transactions(transactionalId) = (epoch, Some(txn))
    txn
  }

  def addOffsetsToTransaction(transactionalId: String, epoch: Int, txn: Txn, groupId: String, offsets: Map[TopicPartition, OffsetAndMetadata]): Unit = synchronized {
    checkEpoch(transactionalId, epoch)
    txn.offsets.getOrElseUpdate(groupId, mutable.Map.empty) ++= offsets
  }

  def endTransaction(transactionalId: String, epoch: Int, txn: Txn, commit: Boolean): Unit = synchronized {
    checkEpoch(transactionalId, epoch)
    endTransaction(txn, commit)
    transactions(transactionalId) = (epoch, None)
  }

  /** Marks the transaction committed/aborted and writes a marker into every partition it touched. */
  private def endTransaction(txn: Txn, commit: Boolean): Unit = {
    txn.state = if (commit) Txn.Committed else Txn.Aborted
    txn.partitions.foreach { tp =>
      topicsByName.get(tp.topic).foreach { t =>
        if (tp.partition >= 0 && tp.partition < t.partitions.size)
          t.partitions(tp.partition).append(System.currentTimeMillis(), null, null, Array.empty, txn, control = true)
      }
    }
    if (commit) txn.offsets.foreach { case (g, offsets) => group(g).offsets ++= offsets }
    notifyAll()
  }

  // ---------------------------------------------------------------- groups

  def group(id: String): Group = synchronized(groups.getOrElseUpdate(id, new Group(id)))

  def commit(groupId: String, offsets: Map[TopicPartition, OffsetAndMetadata]): Unit = synchronized {
    checkOpen()
    group(groupId).offsets ++= offsets
  }

  def committed(groupId: String, tp: TopicPartition): Option[OffsetAndMetadata] = synchronized {
    checkOpen()
    groups.get(groupId).flatMap(_.offsets.get(tp))
  }

  def committedOffsets(groupId: String): java.util.Map[TopicPartition, OffsetAndMetadata] = synchronized {
    checkOpen()
    new java.util.HashMap[TopicPartition, OffsetAndMetadata](groups.get(groupId).map(_.offsets.toMap).getOrElse(Map.empty).asJava)
  }

  def groupIds: Set[String] = synchronized {
    checkOpen()
    groups.keySet.toSet
  }

  /** Joins or updates a member's subscription; a change starts a new generation. */
  def join(groupId: String, memberId: String, topics: Set[String]): Unit = synchronized {
    checkOpen()
    val g = group(groupId)
    if (!g.members.get(memberId).contains(topics)) {
      g.members(memberId) = topics
      g.generation += 1
      notifyAll()
    }
  }

  def leave(groupId: String, memberId: String): Unit = synchronized {
    checkOpen()
    groups.get(groupId).foreach { g =>
      if (g.members.remove(memberId).isDefined) {
        g.generation += 1
        notifyAll()
      }
    }
  }

  /** Range assignment per topic among the members subscribed to it (Kafka's default `RangeAssignor`). */
  def assignment(groupId: String, memberId: String): Set[TopicPartition] = synchronized {
    val g = group(groupId)
    val mine = g.members.getOrElse(memberId, Set.empty)
    mine.toSeq.flatMap { topic =>
      val members = g.members.collect { case (m, ts) if ts.contains(topic) => m }.toIndexedSeq
      val partitions = topicPartitions(topic)
      val i = members.indexOf(memberId)
      val (per, extra) = (partitions.size / members.size, partitions.size % members.size)
      val start = i * per + math.min(i, extra)
      partitions.slice(start, start + per + (if (i < extra) 1 else 0))
    }.toSet
  }

  // ---------------------------------------------------------------- KafkaBroker

  def createProducer(): Producer[Array[Byte], Array[Byte]] = {
    checkOpen()
    new InMemoryProducer(this, new ByteArraySerializer, new ByteArraySerializer, Map.empty)
  }

  def createProducer[K, V](keySerializer: Serializer[K], valueSerializer: Serializer[V]): Producer[K, V] = {
    checkOpen()
    new InMemoryProducer(this, keySerializer, valueSerializer, Map.empty)
  }

  def createProducer[K, V](configs: java.util.Map[String, AnyRef]): Producer[K, V] = {
    val c = configs.asScala.toMap
    checkAddress(c)
    new InMemoryProducer[K, V](this, Configs.instance[Serializer[K]](c, "key.serializer", isKey = true),
      Configs.instance[Serializer[V]](c, "value.serializer", isKey = false), c)
  }

  def createProducer[K, V](properties: java.util.Properties): Producer[K, V] = createProducer[K, V](Configs.of(properties))

  def createConsumer(): Consumer[Array[Byte], Array[Byte]] = {
    checkOpen()
    new InMemoryConsumer(this, new ByteArrayDeserializer, new ByteArrayDeserializer, Map.empty)
  }

  def createConsumer(groupId: String): Consumer[Array[Byte], Array[Byte]] = {
    checkOpen()
    new InMemoryConsumer(this, new ByteArrayDeserializer, new ByteArrayDeserializer, Map("group.id" -> groupId))
  }

  def createConsumer[K, V](groupId: String, keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): Consumer[K, V] = {
    checkOpen()
    new InMemoryConsumer(this, keyDeserializer, valueDeserializer, Map("group.id" -> groupId))
  }

  def createConsumer[K, V](configs: java.util.Map[String, AnyRef]): Consumer[K, V] = {
    val c = configs.asScala.toMap
    checkAddress(c)
    new InMemoryConsumer[K, V](this, Configs.instance[Deserializer[K]](c, "key.deserializer", isKey = true),
      Configs.instance[Deserializer[V]](c, "value.deserializer", isKey = false), c)
  }

  def createConsumer[K, V](properties: java.util.Properties): Consumer[K, V] = createConsumer[K, V](Configs.of(properties))

  def createAdmin(): Admin = { checkOpen(); InMemoryAdmin(this) }

  def createAdmin(configs: java.util.Map[String, AnyRef]): Admin = {
    checkAddress(configs.asScala.toMap)
    InMemoryAdmin(this)
  }

  def createAdmin(properties: java.util.Properties): Admin = createAdmin(Configs.of(properties))

  private val directRoundRobin = mutable.Map.empty[String, Int]
  private def nextDirectRoundRobin(topic: String)(n: Int): Int = synchronized {
    val i = directRoundRobin.getOrElse(topic, -1) + 1
    directRoundRobin(topic) = i
    i % n
  }

  private def utf8(s: String): Array[Byte] = if (s == null) null else s.getBytes(java.nio.charset.StandardCharsets.UTF_8)

  def send(topic: String, value: String): RecordMetadata =
    send(topic, null, value)

  def send(topic: String, key: String, value: String): RecordMetadata =
    append(topic, None, utf8(key), utf8(value), System.currentTimeMillis(), Array.empty, null, nextDirectRoundRobin(topic))

  def send(topic: String, key: String, value: String, timestamp: Long): RecordMetadata =
    append(topic, None, utf8(key), utf8(value), timestamp, Array.empty, null, nextDirectRoundRobin(topic))

  def send(topic: String, partition: Int, key: String, value: String, timestamp: Long): RecordMetadata =
    append(topic, Some(partition), utf8(key), utf8(value), timestamp, Array.empty, null, nextDirectRoundRobin(topic))

  def sendBytes(topic: String, key: Array[Byte], value: Array[Byte]): RecordMetadata =
    append(topic, None, key, value, System.currentTimeMillis(), Array.empty, null, nextDirectRoundRobin(topic))

  private def toByteRecord(r: ProducerRecord[String, String]): ProducerRecord[Array[Byte], Array[Byte]] =
    new ProducerRecord[Array[Byte], Array[Byte]](
      r.topic(), r.partition(), r.timestamp(), utf8(r.key()), utf8(r.value()), r.headers())

  def sendAll(records: ProducerRecord[String, String]*): ju.List[RecordMetadata] =
    sendAll(records.asJava)

  def sendAll(records: ju.List[ProducerRecord[String, String]]): ju.List[RecordMetadata] =
    sendAllBytes(records.asScala.map(toByteRecord).asJava)

  def sendAll(topic: String, keyValues: ju.Map[String, String]): ju.List[RecordMetadata] = {
    val recs = keyValues.entrySet().asScala.map(e => new ProducerRecord[String, String](topic, e.getKey, e.getValue)).toSeq
    sendAll(recs.asJava)
  }

  def sendAllBytes(records: ju.List[ProducerRecord[Array[Byte], Array[Byte]]]): ju.List[RecordMetadata] = synchronized {
    checkOpen()
    val out = new ju.ArrayList[RecordMetadata](records.size())
    val it = records.iterator()
    while (it.hasNext) {
      val r = it.next()
      val ts = if (r.timestamp() != null) r.timestamp().longValue() else System.currentTimeMillis()
      val part = Option(r.partition()).map(_.intValue())
      val hdrs = if (r.headers() == null) Array.empty[Header] else r.headers().toArray
      out.add(append(r.topic(), part, r.key(), r.value(), ts, hdrs, null, nextDirectRoundRobin(r.topic())))
    }
    out
  }

  def sendInTransaction(records: ProducerRecord[String, String]*): ju.List[RecordMetadata] =
    sendInTransaction(records.asJava)

  def sendInTransaction(records: ju.List[ProducerRecord[String, String]]): ju.List[RecordMetadata] = {
    if (records.isEmpty) return ju.Collections.emptyList()
    val futures = new ju.ArrayList[Future[RecordMetadata]](records.size())
    inTransaction { tx =>
      records.forEach(r => futures.add(tx.send(r)))
    }
    val out = new ju.ArrayList[RecordMetadata](futures.size())
    futures.forEach(f => out.add(f.get()))
    out
  }

  def inTransaction(action: JConsumer[KafkaTransaction]): Unit = {
    checkOpen()
    val txId = s"sparky-inmem-tx-${UUID.randomUUID()}"
    val p = new InMemoryProducer[Array[Byte], Array[Byte]](
      this, new ByteArraySerializer, new ByteArraySerializer, Map("transactional.id" -> txId))
    try {
      p.initTransactions()
      p.beginTransaction()
      var aborted = false
      val handle = new KafkaTransaction {
        override def send(record: ProducerRecord[String, String]): Future[RecordMetadata] =
          p.send(toByteRecord(record))
        override def sendBytes(record: ProducerRecord[Array[Byte], Array[Byte]]): Future[RecordMetadata] =
          p.send(record)
        override def abort(): Unit = aborted = true
      }
      try {
        action.accept(handle)
        if (aborted) p.abortTransaction()
        else p.commitTransaction()
      } catch {
        case t: Throwable =>
          try p.abortTransaction()
          catch { case NonFatal(ae) => t.addSuppressed(ae) }
          throw t
      }
    } finally {
      p.close()
    }
  }

  def watch(topics: String*): KafkaTap[String, String] =
    watch().topics(topics: _*).start()

  def watch(): KafkaTapBuilder[String, String] =
    watch(new StringDeserializer, new StringDeserializer)

  def watch[K, V](keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): KafkaTapBuilder[K, V] = {
    checkOpen()
    new PollingKafkaTapBuilder[K, V](
      keyDeserializer,
      valueDeserializer,
      props => createConsumer[K, V](props),
      tap => activeTaps.add(tap),
      tap => activeTaps.remove(tap))
  }

  /** Client settings naming another broker are a mistake: the client would not reach this one. */
  private def checkAddress(configs: Map[String, AnyRef]): Unit = {
    checkOpen()
    Brokers.addressIn(configs).foreach { address =>
      if (!(Brokers.resolve(address) eq this)) throw new org.apache.kafka.common.config.ConfigException(
        s"sparky-kafka: bootstrap.servers=$address is not this broker ($bootstrapServers); " +
          "SparkyExtensions.InMemoryKafka.createProducer/createConsumer/createAdmin(settings) picks the broker by bootstrap.servers")
    }
  }

  def records(topic: String): java.util.List[ConsumerRecord[Array[Byte], Array[Byte]]] =
    records(topic, new ByteArrayDeserializer, new ByteArrayDeserializer)

  def records[K, V](topic: String, keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): java.util.List[ConsumerRecord[K, V]] =
    synchronized {
      checkOpen()
      val t = topicsByName.getOrElse(topic, throw new UnknownTopicOrPartitionException(s"Topic $topic does not exist"))
      t.partitions.zipWithIndex.flatMap { case (log, p) =>
        log.entries.iterator.takeWhile(_.offset < log.lastStable).filter(_.visible(IsolationLevel.READ_COMMITTED))
          .map(e => InMemoryBroker.toRecord(topic, p, e, keyDeserializer, valueDeserializer))
      }.asJava
    }

  def readStrings(topic: String): java.util.List[String] =
    synchronized {
      checkOpen()
      if (!topicsByName.contains(topic)) java.util.Collections.emptyList[String]()
      else readRecords(topic).asScala.map(_.value()).asJava
    }

  def readRecords(topic: String): java.util.List[ConsumerRecord[String, String]] =
    synchronized {
      checkOpen()
      if (!topicsByName.contains(topic)) java.util.Collections.emptyList[ConsumerRecord[String, String]]()
      else records(topic, new StringDeserializer, new StringDeserializer)
    }

  def reset(): Unit = synchronized {
    topicsByName.clear()
    groups.clear()
    transactions.clear()
    metadataVersion += 1
    notifyAll()
  }

  def close(): Unit = {
    activeTaps.asScala.toSeq.foreach { tap =>
      try tap.close()
      catch { case NonFatal(_) => () }
    }
    activeTaps.clear()
    synchronized {
      if (!closed) {
        Brokers.unregister(this)
        reset()
        closed = true
      }
    }
  }

  override def toString: String = s"InMemoryBroker($bootstrapServers)"
}

private[kafka] object InMemoryBroker {

  val Port = 9092

  /** Marks an address as an in-memory broker: only such addresses reach in-memory brokers or swap Spark's Kafka source. */
  val Scheme = "sparkykafka://"

  def isInMemory(address: String): Boolean = address.trim.toLowerCase(java.util.Locale.ROOT).startsWith(Scheme)

  def toRecord[K, V](topic: String, partition: Int, e: Entry, kd: Deserializer[K], vd: Deserializer[V]): ConsumerRecord[K, V] = {
    val headers = new RecordHeaders(e.headers)
    val keyBytes = if (e.key == null) null else e.key.clone()
    val valBytes = if (e.value == null) null else e.value.clone()
    new ConsumerRecord[K, V](topic, partition, e.offset, e.timestamp, e.timestampType,
      if (e.key == null) -1 else e.key.length, if (e.value == null) -1 else e.value.length,
      kd.deserialize(topic, headers, keyBytes), vd.deserialize(topic, headers, valBytes), headers, java.util.Optional.empty[Integer]())
  }
}

private[kafka] object Topic {
  private val Legal = "[a-zA-Z0-9._-]+".r

  /** Kafka's topic name rules. */
  def validate(name: String): Unit = {
    if (name == null || name.isEmpty) throw new InvalidTopicException("Topic name is illegal, it can't be empty")
    if (name == "." || name == "..") throw new InvalidTopicException("Topic name cannot be \".\" or \"..\"")
    if (name.length > 249) throw new InvalidTopicException(s"Topic name is illegal, it can't be longer than 249 characters, topic name: $name")
    if (!Legal.pattern.matcher(name).matches())
      throw new InvalidTopicException(s"""Topic name "$name" is illegal, it contains a character other than ASCII alphanumerics, '.', '_' and '-'""")
  }
}

/** Client settings: serializer instances from class names, classes or instances, as Kafka's clients accept them. */
private[kafka] object Configs {

  def of(p: java.util.Properties): java.util.Map[String, AnyRef] = {
    val m = new java.util.HashMap[String, AnyRef]()
    p.stringPropertyNames().forEach(k => m.put(k, p.getProperty(k)))
    p.forEach((k, v) => m.put(k.toString, v))
    m
  }

  def instance[T](configs: Map[String, AnyRef], key: String, isKey: Boolean): T = {
    val obj: AnyRef = configs.get(key) match {
      case None | Some(null) =>
        throw new org.apache.kafka.common.config.ConfigException(s"""Missing required configuration "$key" which has no default value.""")
      case Some(c: Class[_]) => c.getDeclaredConstructor().newInstance().asInstanceOf[AnyRef]
      case Some(s: String)   => Class.forName(s.trim, true, Thread.currentThread().getContextClassLoader)
          .getDeclaredConstructor().newInstance().asInstanceOf[AnyRef]
      case Some(other)       => other
    }
    obj match {
      case s: Serializer[_]   => s.configure(configs.asJava, isKey)
      case d: Deserializer[_] => d.configure(configs.asJava, isKey)
      case other              => throw new org.apache.kafka.common.config.ConfigException(s"$key: ${other.getClass.getName} is not a (de)serializer")
    }
    obj.asInstanceOf[T]
  }

  def string(configs: Map[String, AnyRef], key: String): Option[String] =
    configs.get(key).filter(_ != null).map(_.toString.trim).filter(_.nonEmpty)
}

/** Broker settings, with Kafka's names. Unknown keys fail: the behaviour they ask for is not simulated. */
private[kafka] final case class BrokerSettings(autoCreateTopics: Boolean, numPartitions: Int, timestampType: TimestampType)

private[kafka] object BrokerSettings {

  val Default: BrokerSettings = BrokerSettings(autoCreateTopics = true, numPartitions = 1, TimestampType.CREATE_TIME)

  val Supported: Seq[String] = Seq("auto.create.topics.enable", "num.partitions", "log.message.timestamp.type")

  def parse(configs: Map[String, String]): BrokerSettings = {
    Settings.rejectUnknown("broker", configs, Supported)
    BrokerSettings(
      autoCreateTopics = configs.get("auto.create.topics.enable").map(Settings.boolean("auto.create.topics.enable", _))
        .getOrElse(Default.autoCreateTopics),
      numPartitions = configs.get("num.partitions").map { v =>
        val n = Settings.int("num.partitions", v)
        if (n < 1) throw Settings.invalid("num.partitions", v, "at least 1")
        n
      }.getOrElse(Default.numPartitions),
      timestampType = configs.get("log.message.timestamp.type").map(Settings.timestampType("log.message.timestamp.type", _))
        .getOrElse(Default.timestampType))
  }
}

/** Topic settings (topic-level overrides of the broker's). */
private[kafka] final case class TopicSettings(timestampType: Option[TimestampType])

private[kafka] object TopicSettings {

  val Default: TopicSettings = TopicSettings(None)

  val Supported: Seq[String] = Seq("message.timestamp.type")

  def parse(configs: Map[String, String]): TopicSettings = {
    Settings.rejectUnknown("topic", configs, Supported)
    TopicSettings(configs.get("message.timestamp.type").map(Settings.timestampType("message.timestamp.type", _)))
  }
}

private[kafka] object Settings {
  import org.apache.kafka.common.config.ConfigException

  def rejectUnknown(kind: String, configs: Map[String, String], supported: Seq[String]): Unit = {
    val unknown = configs.keySet.filterNot(supported.contains).toSeq.sorted
    if (unknown.nonEmpty) throw new ConfigException(
      s"sparky-kafka: unsupported $kind setting(s) ${unknown.mkString(", ")}; supported: ${supported.mkString(", ")}")
  }

  def invalid(key: String, value: String, expected: String): ConfigException =
    new ConfigException(s"sparky-kafka: invalid value '$value' for $key, expected $expected")

  def boolean(key: String, v: String): Boolean = v.trim.toLowerCase(java.util.Locale.ROOT) match {
    case "true"  => true
    case "false" => false
    case _       => throw invalid(key, v, "true or false")
  }

  def int(key: String, v: String): Int = scala.util.Try(v.trim.toInt).toOption.getOrElse(throw invalid(key, v, "an integer"))

  def timestampType(key: String, v: String): TimestampType = v.trim match {
    case "CreateTime"    => TimestampType.CREATE_TIME
    case "LogAppendTime" => TimestampType.LOG_APPEND_TIME
    case _               => throw invalid(key, v, "CreateTime or LogAppendTime")
  }

  def of(p: java.util.Properties): Map[String, String] =
    p.stringPropertyNames().asScala.map(k => k -> p.getProperty(k)).toMap
}
