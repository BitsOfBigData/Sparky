package com.bitsofbigdata.sparky.kafka

import java.util.Properties
import java.util.concurrent.ExecutionException

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.{KafkaBroker, SparkyExtensions}
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

/** Brokers by address (`bootstrap.servers`), broker and topic settings, closing. */
class BrokerAddressSpec extends AnyFunSuite {

  private val kafka = SparkyExtensions.InMemoryKafka

  private def producerProps(bootstrapServers: String): Properties = {
    val p = new Properties()
    p.put("bootstrap.servers", bootstrapServers)
    p.put("key.serializer", classOf[StringSerializer].getName)
    p.put("value.serializer", classOf[StringSerializer].getName)
    p
  }

  private def values(b: KafkaBroker, topic: String): Seq[String] =
    b.records(topic, new StringDeserializer, new StringDeserializer).asScala.map(_.value).toSeq

  private def send(bootstrapServers: String, topic: String, value: String): Unit = {
    val p = kafka.createProducer[String, String](producerProps(bootstrapServers))
    try p.send(new ProducerRecord(topic, value)).get() finally p.close()
  }

  test("clients created from settings go to the broker named by bootstrap.servers") {
    val a = kafka.newBroker()
    val b = kafka.newBroker()
    try {
      assert(a.bootstrapServers.matches("sparkykafka://kafka-[0-9a-f]{8}:9092"), a.bootstrapServers)
      assert(a.bootstrapServers != b.bootstrapServers)
      send(a.bootstrapServers, "t", "to-a")
      send(b.bootstrapServers, "t", "to-b")
      assert(values(a, "t") == Seq("to-a"))
      assert(values(b, "t") == Seq("to-b"))
      assert(kafka.broker(a.bootstrapServers) eq a)

      val c = new Properties()
      c.put("bootstrap.servers", b.bootstrapServers)
      c.put("key.deserializer", classOf[StringDeserializer].getName)
      c.put("value.deserializer", classOf[StringDeserializer].getName)
      c.put("group.id", "g")
      c.put("auto.offset.reset", "earliest")
      val consumer = kafka.createConsumer[String, String](c)
      consumer.subscribe(java.util.Collections.singletonList("t"))
      assert(consumer.poll(java.time.Duration.ZERO).asScala.map(_.value).toSeq == Seq("to-b"))
      consumer.close()
    } finally { a.close(); b.close() }
  }

  test("without bootstrap.servers, clients use the default broker sparkykafka://default:9092") {
    assert(kafka.bootstrapServers == "sparkykafka://default:9092")
    val p = new Properties()
    p.put("key.serializer", classOf[StringSerializer].getName)
    p.put("value.serializer", classOf[StringSerializer].getName)
    kafka.createProducer[String, String](p).send(new ProducerRecord("default-only", "v")).get()
    assert(values(kafka, "default-only") == Seq("v"))
    send("sparkykafka://default:9092", "default-only", "w")
    assert(values(kafka, "default-only") == Seq("v", "w"))
  }

  test("an unknown address fails instead of creating an empty broker") {
    val typo = intercept[ConfigException](send("sparkykafka://kafka-00000000:9092", "t", "v"))
    assert(typo.getMessage.contains("no in-memory Kafka broker at 'sparkykafka://kafka-00000000:9092'"), typo.getMessage)
    assert(typo.getMessage.contains("mistyped"), typo.getMessage)
    assert(typo.getMessage.contains("newBroker()"))
    // a Docker host that looks like ours is still a real broker: only the scheme marks in-memory
    val real = intercept[ConfigException](send("sparky-kafka-host:9092", "t", "v"))
    assert(real.getMessage.contains("still point at real Kafka"), real.getMessage)
  }

  test("a broker refuses settings that name another broker") {
    val a = kafka.newBroker()
    val b = kafka.newBroker()
    try {
      val e = intercept[ConfigException](a.createProducer[String, String](producerProps(b.bootstrapServers)))
      assert(e.getMessage.contains("is not this broker"), e.getMessage)
      a.createProducer[String, String](producerProps(a.bootstrapServers)).close() // its own address is fine
    } finally { a.close(); b.close() }
  }

  test("a closed broker is forgotten and its clients fail; the default broker cannot be closed") {
    val a = kafka.newBroker()
    val producer = a.createProducer(new StringSerializer, new StringSerializer)
    a.close()
    intercept[ConfigException](send(a.bootstrapServers, "t", "v"))
    intercept[IllegalStateException](producer.send(new ProducerRecord("t", "v")))
    intercept[IllegalStateException](a.records("t"))
    intercept[UnsupportedOperationException](kafka.close())
  }

  test("broker settings: num.partitions, auto.create.topics.enable, log.message.timestamp.type") {
    val b = kafka.newBroker(java.util.Map.of("num.partitions", "3", "log.message.timestamp.type", "LogAppendTime"))
    try {
      send(b.bootstrapServers, "auto", "v")
      assert(b.createAdmin().describeTopics(java.util.Collections.singletonList("auto")).allTopicNames().get().get("auto").partitions().size == 3)
      val before = System.currentTimeMillis()
      val p = b.createProducer(new StringSerializer, new StringSerializer)
      val md = p.send(new ProducerRecord("auto", null, 1000L, "k", "v")).get()
      val r = b.records("auto", new StringDeserializer, new StringDeserializer).asScala.find(_.key == "k").get
      assert(r.timestampType == TimestampType.LOG_APPEND_TIME && r.timestamp >= before, r)
      assert(md.timestamp == r.timestamp)
    } finally b.close()

    val strict = kafka.newBroker(java.util.Map.of("auto.create.topics.enable", "false"))
    try {
      val p = strict.createProducer(new StringSerializer, new StringSerializer)
      val e = intercept[ExecutionException](p.send(new ProducerRecord("missing", "v")).get())
      assert(e.getCause.isInstanceOf[UnknownTopicOrPartitionException], e.getCause)
      strict.createTopic("present")
      p.send(new ProducerRecord("present", "v")).get()
      assert(values(strict, "present") == Seq("v"))
    } finally strict.close()
  }

  test("topic settings: message.timestamp.type overrides the broker's") {
    val b = kafka.newBroker()
    try {
      b.createTopic("appended", 1, java.util.Map.of("message.timestamp.type", "LogAppendTime"))
      b.createAdmin().createTopics(java.util.Collections.singletonList(
        new NewTopic("appended-admin", 2, 1.toShort).configs(java.util.Map.of("message.timestamp.type", "LogAppendTime")))).all().get()
      val p = b.createProducer(new StringSerializer, new StringSerializer)
      Seq("appended", "appended-admin", "created").foreach(t => p.send(new ProducerRecord(t, null, 1000L, "k", "v")).get())
      def ts(t: String) = b.records(t, new StringDeserializer, new StringDeserializer).get(0)
      assert(ts("appended").timestampType == TimestampType.LOG_APPEND_TIME)
      assert(ts("appended-admin").timestampType == TimestampType.LOG_APPEND_TIME)
      assert(ts("created").timestampType == TimestampType.CREATE_TIME && ts("created").timestamp == 1000L)
    } finally b.close()
  }

  test("unknown or invalid settings fail with the supported keys") {
    val broker = intercept[ConfigException](kafka.newBroker(java.util.Map.of("log.retention.ms", "1000")))
    assert(broker.getMessage.contains("unsupported broker setting(s) log.retention.ms"), broker.getMessage)
    assert(broker.getMessage.contains("num.partitions"))
    intercept[ConfigException](kafka.newBroker(java.util.Map.of("num.partitions", "0")))
    intercept[ConfigException](kafka.newBroker(java.util.Map.of("log.message.timestamp.type", "Now")))

    val b = kafka.newBroker()
    try {
      val topic = intercept[ConfigException](b.createTopic("t", 1, java.util.Map.of("cleanup.policy", "compact")))
      assert(topic.getMessage.contains("unsupported topic setting(s) cleanup.policy"), topic.getMessage)
      val admin = intercept[ExecutionException](b.createAdmin().createTopics(java.util.Collections.singletonList(
        new NewTopic("t", 1, 1.toShort).configs(java.util.Map.of("retention.ms", "1")))).all().get())
      assert(admin.getCause.isInstanceOf[ConfigException], admin.getCause)
    } finally b.close()
  }

  test("functions on Spark executors reach their broker through the settings; concurrent jobs share nothing") {
    val spark = SparkSession.builder().master("local[4]").appName("broker-address").config("spark.ui.enabled", "false").getOrCreate()
    try {
      val brokers = Seq.fill(3)(kafka.newBroker())
      try {
        val jobs = brokers.zipWithIndex.map { case (b, i) =>
          val props = producerProps(b.bootstrapServers) // all a task needs: serializable settings
          Future {
            spark.sparkContext.parallelize(1 to 20, 4).foreachPartition { rows =>
              val p = SparkyExtensions.InMemoryKafka.createProducer[String, String](props)
              try rows.foreach(n => p.send(new ProducerRecord("out", s"job$i-$n")).get()) finally p.close()
            }
          }
        }
        Await.result(Future.sequence(jobs), 2.minutes)
        brokers.zipWithIndex.foreach { case (b, i) =>
          assert(values(b, "out").sorted == (1 to 20).map(n => s"job$i-$n").sorted, b)
        }
      } finally brokers.foreach(_.close())

      // A plain SparkSession.builder() has no Sparky Kafka extension: sparkykafka:// fails loudly instead of hanging.
      val plainBroker = kafka.newBroker()
      try {
        val ex = intercept[Exception] {
          spark.read.format("kafka")
            .option("kafka.bootstrap.servers", plainBroker.bootstrapServers)
            .option("subscribe", "t")
            .load()
            .collect()
        }
        val chain = Iterator.iterate[Throwable](ex)(_.getCause).takeWhile(_ != null).map(t => s"${t.getClass.getSimpleName}: ${t.getMessage}").mkString(" -> ")
        assert(chain.contains("Invalid url") || chain.contains("No resolvable bootstrap urls") || chain.contains("sparkykafka"), chain)
      } finally plainBroker.close()
    } finally spark.stop()
  }
}
