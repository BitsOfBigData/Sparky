package com.bitsofbigdata.sparky.kafka

import java.{util => ju}
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.UUID
import java.util.concurrent.{CopyOnWriteArrayList, ExecutionException, Future, TimeUnit}
import java.util.function.{Consumer => JConsumer}

import scala.collection.mutable.ArrayBuffer
import com.bitsofbigdata.sparky.internal.JavaCompat._
import scala.util.control.NonFatal

import com.bitsofbigdata.sparky.{KafkaBroker, KafkaTap, KafkaTapBuilder, KafkaTransaction}
import org.apache.kafka.clients.admin.{Admin, AdminClientConfig, NewTopic}
import org.apache.kafka.clients.consumer.{Consumer, ConsumerConfig, ConsumerRecord, KafkaConsumer, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{KafkaProducer, Producer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.{TopicExistsException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.serialization.{ByteArrayDeserializer, ByteArraySerializer, Deserializer, Serializer, StringDeserializer, StringSerializer}

/**
 * [[KafkaBroker]] backed by a real Kafka broker (e.g. a Testcontainers Docker container or an
 * external `bootstrapServers`). All clients get Sparky's fast test defaults automatically
 * (`fetch.max.wait.ms=10`, `retry.backoff.ms=10`, `linger.ms=0`, `acks=1`, no group rebalance wait),
 * topic creation waits briefly for partition leaders so immediate sends do not hit
 * `NOT_LEADER_OR_FOLLOWER`, and managed internal clients / [[KafkaTap]]s close cleanly on `close()`.
 */
private[kafka] final class RealKafkaBroker(
    val bootstrapServers: String,
    defaultPartitions: Int,
    onClose: () => Unit) extends KafkaBroker {

  @volatile private var closed = false
  private val activeTaps = new CopyOnWriteArrayList[AutoCloseable]()

  private val adminLock    = new AnyRef
  private val producerLock = new AnyRef
  private val txLock       = new AnyRef
  private val consumerLock = new AnyRef

  @volatile private var _admin: Admin = _
  @volatile private var _producer: Producer[Array[Byte], Array[Byte]] = _
  @volatile private var _txProducer: Producer[Array[Byte], Array[Byte]] = _
  @volatile private var _consumer: Consumer[Array[Byte], Array[Byte]] = _

  private def checkOpen(): Unit =
    if (closed) throw new IllegalStateException(s"sparky-kafka: RealKafkaBroker($bootstrapServers) was closed")

  private def internalAdmin: Admin = adminLock.synchronized {
    checkOpen()
    if (_admin == null) _admin = createAdmin()
    _admin
  }

  private def internalProducer: Producer[Array[Byte], Array[Byte]] = producerLock.synchronized {
    checkOpen()
    if (_producer == null) _producer = createProducer()
    _producer
  }

  private def internalTxProducer: Producer[Array[Byte], Array[Byte]] = txLock.synchronized {
    checkOpen()
    if (_txProducer == null) {
      val props = new ju.HashMap[String, AnyRef]()
      props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
      props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
      props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[ByteArraySerializer].getName)
      props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, s"sparky-tx-${UUID.randomUUID()}")
      props.put(ProducerConfig.ACKS_CONFIG, "all")
      props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
      props.put(ProducerConfig.LINGER_MS_CONFIG, "0")
      props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "10")
      org.apache.spark.sql.kafka010.sparky.KafkaVersionCompat.retryBackoffMaxMsConfig.foreach(props.put(_, "100"))
      props.put(ProducerConfig.RECONNECT_BACKOFF_MS_CONFIG, "10")
      props.put(ProducerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "100")
      val p = new KafkaProducer[Array[Byte], Array[Byte]](props)
      p.initTransactions()
      _txProducer = p
    }
    _txProducer
  }

  private def internalConsumer: Consumer[Array[Byte], Array[Byte]] = {
    checkOpen()
    if (_consumer == null) {
      val props = new ju.HashMap[String, AnyRef]()
      props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
      props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[ByteArrayDeserializer].getName)
      props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[ByteArrayDeserializer].getName)
      props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
      props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
      props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
      props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "10")
      props.put(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, "10")
      org.apache.spark.sql.kafka010.sparky.KafkaVersionCompat.retryBackoffMaxMsConfig.foreach(props.put(_, "100"))
      props.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, "10")
      props.put(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "100")
      _consumer = new KafkaConsumer[Array[Byte], Array[Byte]](props)
    }
    _consumer
  }

  // ---------------------------------------------------------------- topics

  override def createTopic(name: String, partitions: Int): Unit =
    createTopic(name, partitions, ju.Collections.emptyMap[String, String]())

  override def createTopic(name: String, partitions: Int, configs: ju.Map[String, String]): Unit = {
    checkOpen()
    val nt = new NewTopic(name, partitions, 1.toShort)
    if (configs != null && !configs.isEmpty) nt.configs(configs)
    createNewTopics(Seq(nt))
  }

  override def createTopic(name: String): Unit = createTopic(name, defaultPartitions)

  override def createTopics(names: String*): Unit =
    createTopics(names.asJava, defaultPartitions)

  override def createTopics(names: ju.Collection[String], partitions: Int): Unit = {
    checkOpen()
    val distinct = names.asScala.filter(n => n != null && n.nonEmpty).toSeq.distinct
    if (distinct.nonEmpty) {
      createNewTopics(distinct.map(n => new NewTopic(n, partitions, 1.toShort)))
    }
  }

  private def createNewTopics(newTopics: Seq[NewTopic]): Unit = {
    val result = internalAdmin.createTopics(newTopics.asJava)
    val wantedPartitions = newTopics.map(t => t.name() -> t.numPartitions()).toMap
    result.values().asScala.foreach { case (name, future) =>
      try future.get(30, TimeUnit.SECONDS)
      catch {
        case e: ExecutionException if e.getCause.isInstanceOf[TopicExistsException] =>
          // Match InMemoryBroker: idempotent when partition count matches, else rethrow.
          val desc = internalAdmin.describeTopics(ju.Collections.singletonList(name)).allTopicNames().get(10, TimeUnit.SECONDS).get(name)
          if (desc.partitions().size() != wantedPartitions(name)) throw e.getCause
        case e: ExecutionException => throw e.getCause
      }
    }
    awaitTopicLeaders(newTopics.map(_.name()))
  }

  /**
   * Waits briefly (typically 1-5 ms) until KRaft has propagated partition leaders to the broker's
   * metadata cache, eliminating `NOT_LEADER_OR_FOLLOWER` retries on the immediate next `send()`.
   */
  private def awaitTopicLeaders(topicNames: Seq[String]): Unit = {
    val deadlineNs = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
    var ready = false
    while (!ready && System.nanoTime() < deadlineNs) {
      try {
        val descriptions = internalAdmin.describeTopics(topicNames.asJava).allTopicNames().get(5, TimeUnit.SECONDS)
        ready = topicNames.forall { name =>
          val d = descriptions.get(name)
          d != null && !d.partitions().isEmpty && d.partitions().asScala.forall(p => p.leader() != null && p.leader().id() >= 0)
        }
      } catch {
        case NonFatal(_) => ready = false
      }
      if (!ready) Thread.sleep(5L)
    }
  }

  override def deleteTopic(name: String): Unit = {
    checkOpen()
    try internalAdmin.deleteTopics(ju.Collections.singletonList(name)).all().get(15, TimeUnit.SECONDS)
    catch {
      case e: ExecutionException if e.getCause.isInstanceOf[UnknownTopicOrPartitionException] => ()
      case e: ExecutionException => throw e.getCause
    }
  }

  override def topics(): ju.Set[String] = {
    checkOpen()
    val all = internalAdmin.listTopics().names().get(15, TimeUnit.SECONDS)
    val filtered = new ju.TreeSet[String]()
    all.asScala.filterNot(_.startsWith("__")).foreach(filtered.add)
    filtered
  }

  // ---------------------------------------------------------------- clients (pre-tuned)

  private def tunedProducerConfigs(overrides: Map[String, AnyRef]): ju.Map[String, AnyRef] = {
    val m = new ju.HashMap[String, AnyRef]()
    m.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    m.put(ProducerConfig.LINGER_MS_CONFIG, "0")
    m.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "10")
    org.apache.spark.sql.kafka010.sparky.KafkaVersionCompat.retryBackoffMaxMsConfig.foreach(m.put(_, "100"))
    m.put(ProducerConfig.RECONNECT_BACKOFF_MS_CONFIG, "10")
    m.put(ProducerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "100")
    val wantsIdempotence =
      overrides.contains(ProducerConfig.TRANSACTIONAL_ID_CONFIG) ||
        overrides.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG).exists(v => String.valueOf(v).equalsIgnoreCase("true"))
    if (!wantsIdempotence) {
      m.put(ProducerConfig.ACKS_CONFIG, "1")
      m.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false")
    }
    overrides.foreach { case (k, v) => m.put(k, v) }
    m
  }

  private def tunedConsumerConfigs(overrides: Map[String, AnyRef]): ju.Map[String, AnyRef] = {
    val m = new ju.HashMap[String, AnyRef]()
    m.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    m.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "10")
    m.put(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, "10")
    org.apache.spark.sql.kafka010.sparky.KafkaVersionCompat.retryBackoffMaxMsConfig.foreach(m.put(_, "100"))
    m.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, "10")
    m.put(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "100")
    overrides.foreach { case (k, v) => m.put(k, v) }
    m
  }

  private def tunedAdminConfigs(overrides: Map[String, AnyRef]): ju.Map[String, AnyRef] = {
    val m = new ju.HashMap[String, AnyRef]()
    m.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    m.put(AdminClientConfig.RETRY_BACKOFF_MS_CONFIG, "10")
    org.apache.spark.sql.kafka010.sparky.KafkaVersionCompat.retryBackoffMaxMsConfig.foreach(m.put(_, "100"))
    m.put(AdminClientConfig.RECONNECT_BACKOFF_MS_CONFIG, "10")
    m.put(AdminClientConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "100")
    overrides.foreach { case (k, v) => m.put(k, v) }
    m
  }

  override def createProducer(): Producer[Array[Byte], Array[Byte]] =
    createProducer(new ByteArraySerializer, new ByteArraySerializer)

  override def createProducer[K, V](keySerializer: Serializer[K], valueSerializer: Serializer[V]): Producer[K, V] = {
    checkOpen()
    new KafkaProducer[K, V](tunedProducerConfigs(Map.empty), keySerializer, valueSerializer)
  }

  override def createProducer[K, V](configs: ju.Map[String, AnyRef]): Producer[K, V] = {
    checkOpen()
    val overrides = configs.asScala.toMap
    val merged = tunedProducerConfigs(overrides)
    (overrides.get(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG), overrides.get(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG)) match {
      case (Some(ks: Serializer[_]), Some(vs: Serializer[_])) =>
        merged.remove(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)
        merged.remove(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG)
        new KafkaProducer[K, V](merged, ks.asInstanceOf[Serializer[K]], vs.asInstanceOf[Serializer[V]])
      case _ =>
        new KafkaProducer[K, V](merged)
    }
  }

  override def createProducer[K, V](properties: ju.Properties): Producer[K, V] =
    createProducer[K, V](Configs.of(properties))

  override def createConsumer(): Consumer[Array[Byte], Array[Byte]] = {
    checkOpen()
    new KafkaConsumer[Array[Byte], Array[Byte]](tunedConsumerConfigs(Map.empty), new ByteArrayDeserializer, new ByteArrayDeserializer)
  }

  override def createConsumer(groupId: String): Consumer[Array[Byte], Array[Byte]] =
    createConsumer(groupId, new ByteArrayDeserializer, new ByteArrayDeserializer)

  override def createConsumer[K, V](groupId: String, keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): Consumer[K, V] = {
    checkOpen()
    val cfg = tunedConsumerConfigs(Map(ConsumerConfig.GROUP_ID_CONFIG -> groupId))
    new KafkaConsumer[K, V](cfg, keyDeserializer, valueDeserializer)
  }

  override def createConsumer[K, V](configs: ju.Map[String, AnyRef]): Consumer[K, V] = {
    checkOpen()
    val overrides = configs.asScala.toMap
    val merged = tunedConsumerConfigs(overrides)
    (overrides.get(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG), overrides.get(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG)) match {
      case (Some(kd: Deserializer[_]), Some(vd: Deserializer[_])) =>
        merged.remove(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG)
        merged.remove(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG)
        new KafkaConsumer[K, V](merged, kd.asInstanceOf[Deserializer[K]], vd.asInstanceOf[Deserializer[V]])
      case _ =>
        new KafkaConsumer[K, V](merged)
    }
  }

  override def createConsumer[K, V](properties: ju.Properties): Consumer[K, V] =
    createConsumer[K, V](Configs.of(properties))

  override def createAdmin(): Admin = {
    checkOpen()
    Admin.create(tunedAdminConfigs(Map.empty))
  }

  override def createAdmin(configs: ju.Map[String, AnyRef]): Admin = {
    checkOpen()
    Admin.create(tunedAdminConfigs(configs.asScala.toMap))
  }

  override def createAdmin(properties: ju.Properties): Admin =
    createAdmin(Configs.of(properties))

  // ---------------------------------------------------------------- sending (single, pipelined, tx)

  private def utf8(s: String): Array[Byte] = if (s == null) null else s.getBytes(StandardCharsets.UTF_8)

  private def toByteRecord(r: ProducerRecord[String, String]): ProducerRecord[Array[Byte], Array[Byte]] =
    new ProducerRecord[Array[Byte], Array[Byte]](
      r.topic(), r.partition(), r.timestamp(), utf8(r.key()), utf8(r.value()), r.headers())

  private def awaitMetadata(f: Future[RecordMetadata]): RecordMetadata =
    try f.get(15, TimeUnit.SECONDS)
    catch { case e: ExecutionException => throw e.getCause }

  override def send(topic: String, value: String): RecordMetadata =
    send(topic, null, value)

  override def send(topic: String, key: String, value: String): RecordMetadata =
    sendBytes(topic, utf8(key), utf8(value))

  override def send(topic: String, key: String, value: String, timestamp: Long): RecordMetadata =
    awaitMetadata(internalProducer.send(new ProducerRecord[Array[Byte], Array[Byte]](topic, null, timestamp, utf8(key), utf8(value))))

  override def send(topic: String, partition: Int, key: String, value: String, timestamp: Long): RecordMetadata =
    awaitMetadata(internalProducer.send(new ProducerRecord[Array[Byte], Array[Byte]](topic, partition, timestamp, utf8(key), utf8(value))))

  override def sendBytes(topic: String, key: Array[Byte], value: Array[Byte]): RecordMetadata =
    awaitMetadata(internalProducer.send(new ProducerRecord[Array[Byte], Array[Byte]](topic, key, value)))

  override def sendAll(records: ProducerRecord[String, String]*): ju.List[RecordMetadata] =
    sendAll(records.asJava)

  override def sendAll(records: ju.List[ProducerRecord[String, String]]): ju.List[RecordMetadata] =
    sendAllBytes(records.asScala.map(toByteRecord).asJava)

  override def sendAll(topic: String, keyValues: ju.Map[String, String]): ju.List[RecordMetadata] = {
    val recs = keyValues.entrySet().asScala.map(e => new ProducerRecord[String, String](topic, e.getKey, e.getValue)).toSeq
    sendAll(recs.asJava)
  }

  override def sendAllBytes(records: ju.List[ProducerRecord[Array[Byte], Array[Byte]]]): ju.List[RecordMetadata] = {
    if (records.isEmpty) return ju.Collections.emptyList()
    val p = internalProducer
    val futures = new ju.ArrayList[Future[RecordMetadata]](records.size())
    val it = records.iterator()
    while (it.hasNext) futures.add(p.send(it.next()))
    p.flush()
    val results = new ju.ArrayList[RecordMetadata](futures.size())
    futures.forEach(f => results.add(awaitMetadata(f)))
    results
  }

  override def sendInTransaction(records: ProducerRecord[String, String]*): ju.List[RecordMetadata] =
    sendInTransaction(records.asJava)

  override def sendInTransaction(records: ju.List[ProducerRecord[String, String]]): ju.List[RecordMetadata] = {
    if (records.isEmpty) return ju.Collections.emptyList()
    val futures = new ju.ArrayList[Future[RecordMetadata]](records.size())
    inTransaction { tx =>
      records.forEach(r => futures.add(tx.send(r)))
    }
    val results = new ju.ArrayList[RecordMetadata](futures.size())
    futures.forEach(f => results.add(awaitMetadata(f)))
    results
  }

  override def inTransaction(action: JConsumer[KafkaTransaction]): Unit = txLock.synchronized {
    val p = internalTxProducer
    var aborted = false
    p.beginTransaction()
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
  }

  // ---------------------------------------------------------------- reading & watching

  override def records(topic: String): ju.List[ConsumerRecord[Array[Byte], Array[Byte]]] =
    records(topic, new ByteArrayDeserializer, new ByteArrayDeserializer)

  override def records[K, V](topic: String, keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): ju.List[ConsumerRecord[K, V]] =
    consumerLock.synchronized {
      val c = internalConsumer
      val infos = c.partitionsFor(topic, Duration.ofSeconds(10))
      if (infos == null || infos.isEmpty) return ju.Collections.emptyList()
      val tps = infos.asScala.map(pi => new TopicPartition(topic, pi.partition())).toSeq.sortBy(_.partition()).asJava
      try {
        c.assign(tps)
        c.seekToBeginning(tps)
        val endOffsets = c.endOffsets(tps, Duration.ofSeconds(10))
        val expectedNonEmpty = tps.asScala.exists(tp => endOffsets.getOrDefault(tp, 0L) > 0L)
        if (!expectedNonEmpty) return ju.Collections.emptyList()

        val raw = ArrayBuffer.empty[ConsumerRecord[Array[Byte], Array[Byte]]]
        val deadlineNs = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
        while (!tps.asScala.forall(tp => c.position(tp) >= endOffsets.getOrDefault(tp, 0L)) && System.nanoTime() < deadlineNs) {
          val polled = c.poll(Duration.ofMillis(20))
          val it = polled.iterator()
          while (it.hasNext) raw += it.next()
        }
        val sorted = raw.sortBy(r => (r.partition(), r.offset()))
        val out = new ju.ArrayList[ConsumerRecord[K, V]](sorted.size)
        sorted.foreach { r =>
          val k = keyDeserializer.deserialize(r.topic(), r.headers(), r.key())
          val v = valueDeserializer.deserialize(r.topic(), r.headers(), r.value())
          out.add(new ConsumerRecord[K, V](
            r.topic(), r.partition(), r.offset(), r.timestamp(), r.timestampType(),
            r.serializedKeySize(), r.serializedValueSize(), k, v, r.headers(), r.leaderEpoch()))
        }
        out
      } finally {
        try c.assign(ju.Collections.emptyList())
        catch { case NonFatal(_) => () }
      }
    }

  override def readStrings(topic: String): ju.List[String] =
    readRecords(topic).asScala.map(_.value()).asJava

  override def readRecords(topic: String): ju.List[ConsumerRecord[String, String]] =
    records(topic, new StringDeserializer, new StringDeserializer)

  override def watch(topics: String*): KafkaTap[String, String] =
    watch().topics(topics: _*).start()

  override def watch(): KafkaTapBuilder[String, String] =
    watch(new StringDeserializer, new StringDeserializer)

  override def watch[K, V](keyDeserializer: Deserializer[K], valueDeserializer: Deserializer[V]): KafkaTapBuilder[K, V] = {
    checkOpen()
    new PollingKafkaTapBuilder[K, V](
      keyDeserializer,
      valueDeserializer,
      props => createConsumer[K, V](props),
      tap => activeTaps.add(tap),
      tap => activeTaps.remove(tap))
  }

  override def committedOffsets(groupId: String): ju.Map[TopicPartition, OffsetAndMetadata] = {
    checkOpen()
    val res = internalAdmin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(15, TimeUnit.SECONDS)
    new ju.HashMap[TopicPartition, OffsetAndMetadata](res)
  }

  override def reset(): Unit = {
    checkOpen()
    val existing = topics()
    if (!existing.isEmpty) {
      try internalAdmin.deleteTopics(existing).all().get(15, TimeUnit.SECONDS)
      catch {
        case e: ExecutionException if e.getCause.isInstanceOf[UnknownTopicOrPartitionException] => ()
        case e: ExecutionException => throw e.getCause
      }
    }
  }

  override def close(): Unit = if (!closed) {
    closed = true
    activeTaps.asScala.toSeq.foreach { tap =>
      try tap.close()
      catch { case NonFatal(_) => () }
    }
    activeTaps.clear()
    consumerLock.synchronized {
      if (_consumer != null) {
        try _consumer.close(Duration.ofSeconds(2))
        catch { case NonFatal(_) => () }
        _consumer = null
      }
    }
    producerLock.synchronized {
      if (_producer != null) {
        try _producer.close(Duration.ofSeconds(2))
        catch { case NonFatal(_) => () }
        _producer = null
      }
    }
    txLock.synchronized {
      if (_txProducer != null) {
        try _txProducer.close(Duration.ofSeconds(2))
        catch { case NonFatal(_) => () }
        _txProducer = null
      }
    }
    adminLock.synchronized {
      if (_admin != null) {
        try _admin.close(Duration.ofSeconds(2))
        catch { case NonFatal(_) => () }
        _admin = null
      }
    }
    onClose()
  }

  override def toString: String = s"RealKafkaBroker($bootstrapServers)"
}
