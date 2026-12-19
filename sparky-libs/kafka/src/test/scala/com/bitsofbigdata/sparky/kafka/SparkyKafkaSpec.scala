package com.bitsofbigdata.sparky.kafka

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.{Collections, Properties}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.regex.Pattern

import scala.collection.mutable
import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.{KafkaBroker, SparkyExtensions}
import org.apache.kafka.clients.admin.{ListConsumerGroupOffsetsSpec, ListOffsetsOptions, NewTopic, OffsetSpec, RecordsToDelete}
import org.apache.kafka.clients.consumer.{Consumer, ConsumerRebalanceListener, NoOffsetForPartitionException, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{Producer, ProducerRecord}
import org.apache.kafka.common.{IsolationLevel, TopicPartition}
import org.apache.kafka.common.errors.{ProducerFencedException, TopicExistsException, WakeupException}
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.apache.kafka.common.utils.Utils
import org.scalatest.funsuite.AnyFunSuite

class SparkyKafkaSpec extends AnyFunSuite {

  private def strings(b: KafkaBroker): Producer[String, String] = b.createProducer(new StringSerializer, new StringSerializer)

  private def consumer(b: KafkaBroker, group: String, extra: (String, AnyRef)*): Consumer[String, String] = {
    val c = new java.util.HashMap[String, AnyRef]()
    c.put("group.id", group)
    c.put("key.deserializer", classOf[StringDeserializer])
    c.put("value.deserializer", classOf[StringDeserializer])
    c.put("auto.offset.reset", "earliest")
    extra.foreach { case (k, v) => c.put(k, v) }
    b.createConsumer[String, String](c)
  }

  private def values(c: Consumer[String, String]): Seq[String] =
    c.poll(Duration.ZERO).asScala.map(_.value).toSeq

  test("SparkyExtensions.InMemoryKafka is the module's default broker") {
    val kafka = SparkyExtensions.InMemoryKafka
    assert(kafka.isInstanceOf[SparkyKafkaSupport])
    assert(SparkyExtensions.InMemoryKafka eq kafka)
    val p = kafka.createProducer()
    p.send(new ProducerRecord("default-broker-topic", "k".getBytes(UTF_8), "v".getBytes(UTF_8))).get()
    assert(kafka.records("default-broker-topic").asScala.map(r => new String(r.value, UTF_8)) == Seq("v"))
    assert(!kafka.newBroker().topics().contains("default-broker-topic"), "newBroker shares nothing")
  }

  test("a sent record is there when send returns, and the first poll returns it") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    val calledBack = mutable.Buffer.empty[Long]
    val headers = new RecordHeaders().add("trace", "t-1".getBytes(UTF_8))
    val md = strings(b).send(new ProducerRecord("orders", null, 1234L, "o-1", "{\"amount\":5}", headers),
      (m, e) => { assert(e == null); calledBack += m.offset }).get(0, TimeUnit.MILLISECONDS)
    assert(md.offset == 0 && md.partition == 0 && md.timestamp == 1234L && calledBack == Seq(0L))

    val c = consumer(b, "g")
    c.subscribe(java.util.Collections.singletonList("orders"))
    val records = c.poll(Duration.ZERO).asScala.toSeq
    assert(records.map(r => (r.key, r.value, r.offset, r.timestamp)) == Seq(("o-1", "{\"amount\":5}", 0L, 1234L)))
    assert(new String(records.head.headers.lastHeader("trace").value, UTF_8) == "t-1")
    assert(c.poll(Duration.ZERO).isEmpty)
  }

  test("partitions as in Kafka: explicit, murmur2 of the key, else round-robin") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    b.createTopic("t", 3)
    val p = strings(b)
    val keys = Seq("a", "b", "c", "d", "meter-17")
    keys.foreach { k =>
      val expected = Utils.toPositive(Utils.murmur2(k.getBytes(UTF_8))) % 3
      assert(p.send(new ProducerRecord("t", k, "x")).get().partition == expected, k)
    }
    assert((1 to 4).map(_ => p.send(new ProducerRecord[String, String]("t", null, "x")).get().partition) == Seq(0, 1, 2, 0))
    assert(p.send(new ProducerRecord("t", Integer.valueOf(2), "a", "x")).get().partition == 2)
    intercept[IllegalArgumentException](p.send(new ProducerRecord("t", Integer.valueOf(3), "a", "x")))
  }

  test("clients from KafkaProducer/KafkaConsumer-style Properties; other network settings are ignored") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    val pp = new Properties()
    pp.put("bootstrap.servers", b.bootstrapServers)
    pp.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    pp.put("value.serializer", classOf[StringSerializer].getName)
    b.createProducer[String, String](pp).send(new ProducerRecord("p", "k", "v"))
    val cp = new Properties()
    cp.put("bootstrap.servers", b.bootstrapServers)
    cp.put("group.id", "g")
    cp.put("auto.offset.reset", "earliest")
    cp.put("key.deserializer", classOf[StringDeserializer].getName)
    cp.put("value.deserializer", classOf[StringDeserializer].getName)
    val c = b.createConsumer[String, String](cp)
    c.subscribe(java.util.Collections.singletonList("p"))
    assert(values(c) == Seq("v"))
  }

  test("auto.offset.reset: latest (default) skips what was there, earliest reads it, none fails") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    val p = strings(b)
    p.send(new ProducerRecord("t", "k", "old"))
    val latest = consumer(b, "g1", "auto.offset.reset" -> "latest")
    latest.subscribe(java.util.Collections.singletonList("t"))
    assert(values(latest).isEmpty)
    p.send(new ProducerRecord("t", "k", "new"))
    assert(values(latest) == Seq("new"))
    val earliest = consumer(b, "g2")
    earliest.subscribe(java.util.Collections.singletonList("t"))
    assert(values(earliest) == Seq("old", "new"))
    val none = consumer(b, "g3", "auto.offset.reset" -> "none")
    none.subscribe(java.util.Collections.singletonList("t"))
    intercept[NoOffsetForPartitionException](none.poll(Duration.ZERO))
  }

  test("a group shares partitions between members and rebalances when one leaves") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    b.createTopic("t", 4)
    val p = strings(b)
    (0 until 4).foreach(i => p.send(new ProducerRecord("t", Integer.valueOf(i), s"k$i", s"v$i")))
    val events = mutable.Buffer.empty[String]
    def listener(name: String) = new ConsumerRebalanceListener {
      def onPartitionsRevoked(ps: java.util.Collection[TopicPartition]): Unit = if (!ps.isEmpty) events += s"$name-revoked-${ps.size}"
      def onPartitionsAssigned(ps: java.util.Collection[TopicPartition]): Unit = if (!ps.isEmpty) events += s"$name-assigned-${ps.size}"
    }
    val c1 = consumer(b, "g")
    val c2 = consumer(b, "g")
    c1.subscribe(java.util.Collections.singletonList("t"), listener("c1"))
    c2.subscribe(java.util.Collections.singletonList("t"), listener("c2"))
    c1.poll(Duration.ZERO) // c1 alone: all 4
    val fromC2 = values(c2) // c2 joins: range assignment, c1 keeps 0-1, c2 gets 2-3
    val fromC1 = values(c1)
    assert(c1.assignment().asScala.map(_.partition) == Set(0, 1))
    assert(c2.assignment().asScala.map(_.partition) == Set(2, 3))
    assert(fromC2.sorted == Seq("v2", "v3"))
    assert(events.take(2) == Seq("c1-assigned-4", "c2-assigned-2") && events.contains("c1-revoked-2"))
    c2.close()
    p.send(new ProducerRecord("t", Integer.valueOf(3), "k", "after"))
    assert(values(c1) == Seq("after"), "c1 takes over c2's partitions from c2's committed offsets")
    assert(c1.assignment().size == 4)
    assert(fromC1.isEmpty || fromC1.forall(v => v == "v0" || v == "v1"))
  }

  test("committed offsets: a new member continues where the group left off; auto-commit is the default") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    val p = strings(b)
    Seq("a", "b").foreach(v => p.send(new ProducerRecord("t", "k", v)))
    val c1 = consumer(b, "g")
    c1.subscribe(java.util.Collections.singletonList("t"))
    assert(values(c1) == Seq("a", "b"))
    c1.close()
    assert(b.committedOffsets("g").get(new TopicPartition("t", 0)).offset == 2)
    p.send(new ProducerRecord("t", "k", "c"))
    val c2 = consumer(b, "g", "enable.auto.commit" -> "false")
    c2.subscribe(java.util.Collections.singletonList("t"))
    assert(values(c2) == Seq("c"))
    c2.close()
    assert(b.committedOffsets("g").get(new TopicPartition("t", 0)).offset == 2, "no auto-commit")
    val c3 = consumer(b, "g")
    c3.subscribe(java.util.Collections.singletonList("t"))
    assert(values(c3) == Seq("c"))
    c3.commitSync(java.util.Map.of(new TopicPartition("t", 0), new OffsetAndMetadata(0)))
    c3.seek(new TopicPartition("t", 0), 1)
    assert(values(c3) == Seq("b", "c"))
  }

  test("transactions: read_committed sees records on commit only, aborted ones never; markers take offsets") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    val cfg = new java.util.HashMap[String, AnyRef]()
    cfg.put("transactional.id", "tx-1")
    cfg.put("key.serializer", classOf[StringSerializer])
    cfg.put("value.serializer", classOf[StringSerializer])
    val p = b.createProducer[String, String](cfg)
    p.initTransactions()
    val committed = consumer(b, "rc", "isolation.level" -> "read_committed")
    val uncommitted = consumer(b, "ru")
    committed.subscribe(java.util.Collections.singletonList("t"))
    uncommitted.subscribe(java.util.Collections.singletonList("t"))

    p.beginTransaction()
    p.send(new ProducerRecord("t", "k", "a"))
    p.send(new ProducerRecord("t", "k", "b"))
    assert(values(committed).isEmpty)
    assert(values(uncommitted) == Seq("a", "b"))
    p.sendOffsetsToTransaction(java.util.Map.of(new TopicPartition("in", 0), new OffsetAndMetadata(7)), "upstream")
    p.commitTransaction()
    assert(values(committed) == Seq("a", "b"))
    assert(b.committedOffsets("upstream").get(new TopicPartition("in", 0)).offset == 7)

    p.beginTransaction()
    p.send(new ProducerRecord("t", "k", "aborted"))
    p.abortTransaction()
    p.beginTransaction()
    val md = p.send(new ProducerRecord("t", "k", "c")).get()
    p.commitTransaction()
    assert(md.offset == 5, "a, b, commit marker, aborted, abort marker, c")
    assert(values(committed) == Seq("c"))
    assert(b.records("t", new StringDeserializer, new StringDeserializer).asScala.map(_.value) == Seq("a", "b", "c"))
  }

  test("a newer producer with the same transactional.id fences the older one and aborts its transaction") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    def txProducer() = {
      val cfg = new java.util.HashMap[String, AnyRef]()
      cfg.put("transactional.id", "tx")
      cfg.put("key.serializer", classOf[StringSerializer])
      cfg.put("value.serializer", classOf[StringSerializer])
      val p = b.createProducer[String, String](cfg)
      p.initTransactions()
      p
    }
    val old = txProducer()
    old.beginTransaction()
    old.send(new ProducerRecord("t", "k", "zombie"))
    val fresh = txProducer()
    intercept[ProducerFencedException](old.commitTransaction())
    fresh.beginTransaction()
    fresh.send(new ProducerRecord("t", "k", "ok"))
    fresh.commitTransaction()
    assert(b.records("t", new StringDeserializer, new StringDeserializer).asScala.map(_.value) == Seq("ok"))
    intercept[IllegalStateException](strings(b).initTransactions())
  }

  test("poll waits up to its timeout for a record sent from another thread; wakeup interrupts it") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    b.createTopic("t")
    val c = consumer(b, "g")
    c.subscribe(java.util.Collections.singletonList("t"))
    c.poll(Duration.ZERO)
    val pool = Executors.newSingleThreadExecutor()
    try {
      pool.submit((() => { Thread.sleep(200); strings(b).send(new ProducerRecord("t", "k", "late")) }): Runnable)
      val start = System.nanoTime()
      assert(c.poll(Duration.ofSeconds(10)).asScala.map(_.value).toSeq == Seq("late"))
      assert((System.nanoTime() - start) / 1000000 < 5000)
      val polling = new CountDownLatch(1)
      pool.submit((() => { polling.await(); Thread.sleep(100); c.wakeup() }): Runnable)
      polling.countDown()
      intercept[WakeupException](c.poll(Duration.ofSeconds(10)))
    } finally pool.shutdownNow()
  }

  test("pattern subscriptions pick up topics created later") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    val c = consumer(b, "g")
    c.subscribe(Pattern.compile("events-.*"))
    assert(values(c).isEmpty)
    strings(b).send(new ProducerRecord("events-eu", "k", "v1"))
    strings(b).send(new ProducerRecord("other", "k", "x"))
    assert(values(c) == Seq("v1"))
    assert(c.subscription().asScala == Set("events-eu"))
  }

  test("manual assignment without a group; commits need a group") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    strings(b).send(new ProducerRecord("t", "k", "v"))
    val c = b.createConsumer[String, String](java.util.Map.of[String, AnyRef](
      "key.deserializer", classOf[StringDeserializer], "value.deserializer", classOf[StringDeserializer]))
    val tp = new TopicPartition("t", 0)
    c.assign(java.util.Collections.singletonList(tp))
    c.seekToBeginning(Collections.emptyList())
    assert(c.poll(Duration.ZERO).asScala.map(_.value).toSeq == Seq("v"))
    assert(c.position(tp) == 1 && c.endOffsets(java.util.Collections.singletonList(tp)).get(tp) == 1L)
    intercept[org.apache.kafka.common.errors.InvalidGroupIdException](c.commitSync())
  }

  test("Admin: topics, offsets, deleteRecords and group offsets; other calls are unsupported") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    val admin = b.createAdmin()
    admin.createTopics(java.util.Collections.singletonList(new NewTopic("a", 2, 1.toShort))).all().get()
    val e = intercept[java.util.concurrent.ExecutionException](admin.createTopics(java.util.Collections.singletonList(new NewTopic("a", 2, 1.toShort))).all().get())
    assert(e.getCause.isInstanceOf[TopicExistsException])
    assert(admin.listTopics().names().get().asScala == Set("a"))
    assert(admin.describeTopics(java.util.Collections.singletonList("a")).allTopicNames().get().get("a").partitions.size == 2)

    val p = strings(b)
    Seq(100L, 200L, 300L).foreach(ts => p.send(new ProducerRecord("a", Integer.valueOf(0), ts, "k", s"v$ts")))
    val tp = new TopicPartition("a", 0)
    def offset(spec: OffsetSpec) = admin.listOffsets(java.util.Map.of(tp, spec), new ListOffsetsOptions(IsolationLevel.READ_UNCOMMITTED))
      .partitionResult(tp).get().offset
    assert(offset(OffsetSpec.earliest()) == 0 && offset(OffsetSpec.latest()) == 3 && offset(OffsetSpec.forTimestamp(150)) == 1)

    admin.deleteRecords(java.util.Map.of(tp, RecordsToDelete.beforeOffset(2))).all().get()
    val c = consumer(b, "g")
    c.assign(java.util.Collections.singletonList(tp))
    assert(values(c) == Seq("v300"))
    c.commitSync()
    assert(admin.listConsumerGroupOffsets(java.util.Map.of("g", new ListConsumerGroupOffsetsSpec))
      .partitionsToOffsetAndMetadata("g").get().get(tp).offset == 3)

    admin.deleteTopics(java.util.Collections.singletonList("a")).all().get()
    assert(b.topics().isEmpty)
    val u = intercept[UnsupportedOperationException](admin.describeCluster())
    assert(u.getMessage.contains("describeCluster"))
    admin.close()
  }

  test("reset clears the broker") {
    val b = SparkyExtensions.InMemoryKafka.newBroker()
    strings(b).send(new ProducerRecord("t", "k", "v"))
    b.reset()
    assert(b.topics().isEmpty)
  }
}
