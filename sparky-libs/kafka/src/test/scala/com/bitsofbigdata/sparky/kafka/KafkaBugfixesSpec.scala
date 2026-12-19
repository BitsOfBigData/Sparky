package com.bitsofbigdata.sparky.kafka

import java.time.Duration
import java.util.{Collections, Properties}

import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.SparkyExtensions
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.serialization.{ByteArrayDeserializer, ByteArraySerializer}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class KafkaBugfixesSpec extends AnyFunSuite {

  test("send/readStrings/readRecords convenience helpers and createAdmin(configs) work cleanly") {
    val kafka = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      kafka.send("orders", "k1", "v1")
      kafka.send("orders", "k2", "v2")
      assert(kafka.readStrings("orders").asScala.toSeq == Seq("v1", "v2"))
      assert(kafka.readRecords("orders").asScala.map(r => (r.key(), r.value())).toSeq == Seq("k1" -> "v1", "k2" -> "v2"))
      assert(kafka.readStrings("missing-topic").isEmpty)

      val props = new Properties()
      props.put("bootstrap.servers", kafka.bootstrapServers)
      val admin = SparkyExtensions.InMemoryKafka.createAdmin(props)
      try assert(admin.listTopics().names().get().contains("orders"))
      finally admin.close()
    } finally kafka.close()
  }

  test("seek to Long.MaxValue does not overflow and replay from offset 0") {
    val kafka = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      kafka.send("t", "k1", "v1")
      val props = new Properties()
      props.put("bootstrap.servers", kafka.bootstrapServers)
      props.put("key.deserializer", classOf[ByteArrayDeserializer].getName)
      props.put("value.deserializer", classOf[ByteArrayDeserializer].getName)
      props.put("auto.offset.reset", "none")
      val consumer = kafka.createConsumer[Array[Byte], Array[Byte]](props)
      try {
        val tp = new TopicPartition("t", 0)
        consumer.assign(Collections.singletonList(tp))
        consumer.seek(tp, Long.MaxValue)
        intercept[OffsetOutOfRangeException](consumer.poll(Duration.ofMillis(10)))
      } finally consumer.close()
    } finally kafka.close()
  }

  test("byte arrays sent to or read from the broker are defensively copied") {
    val kafka = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      val key = "k1".getBytes("UTF-8")
      val value = "v1".getBytes("UTF-8")
      kafka.sendBytes("bytes", key, value)
      key(0) = 'X'.toByte
      value(0) = 'Y'.toByte
      assert(kafka.readStrings("bytes").asScala.toSeq == Seq("v1"))
    } finally kafka.close()
  }

  test("consumer rejects invalid isolation.level and non-positive max.poll.records") {
    val kafka = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      val badIso = new Properties()
      badIso.put("key.deserializer", classOf[ByteArrayDeserializer].getName)
      badIso.put("value.deserializer", classOf[ByteArrayDeserializer].getName)
      badIso.put("isolation.level", "read_commited") // typo
      intercept[ConfigException](kafka.createConsumer[Array[Byte], Array[Byte]](badIso))

      val badPoll = new Properties()
      badPoll.put("key.deserializer", classOf[ByteArrayDeserializer].getName)
      badPoll.put("value.deserializer", classOf[ByteArrayDeserializer].getName)
      badPoll.put("max.poll.records", "0")
      intercept[ConfigException](kafka.createConsumer[Array[Byte], Array[Byte]](badPoll))

      // Empty interceptor.classes list should be accepted by producer
      val okProd = new java.util.HashMap[String, AnyRef]()
      okProd.put("key.serializer", classOf[ByteArraySerializer].getName)
      okProd.put("value.serializer", classOf[ByteArraySerializer].getName)
      okProd.put("interceptor.classes", Collections.emptyList())
      val p = kafka.createProducer[Array[Byte], Array[Byte]](okProd)
      p.close()
    } finally kafka.close()
  }

  test("Spark Kafka read inside SQL subquery routes to in-memory broker") {
    val spark = com.bitsofbigdata.sparky.SparkySession.builder()
      .profile(com.bitsofbigdata.sparky.SparkyProfiles.stock(com.bitsofbigdata.sparky.SparkyComponents.NONE))
      .master("local[2]").appName("kafka-bugfixes")
      .config("spark.ui.enabled", "false").getOrCreate()
    val kafka = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      kafka.send("allowed", "1", "a")
      kafka.send("allowed", "2", "b")
      spark.read.format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrapServers)
        .option("subscribe", "allowed")
        .load()
        .selectExpr("CAST(CAST(key AS STRING) AS INT) AS id")
        .createOrReplaceTempView("kafka_ids")

      val matched = spark.sql("SELECT id FROM VALUES (1), (2), (3) AS t(id) WHERE id IN (SELECT id FROM kafka_ids)")
        .orderBy("id").collect().map(_.getInt(0)).toSeq
      assert(matched == Seq(1, 2))
    } finally {
      spark.catalog.dropTempView("kafka_ids")
      kafka.close()
      spark.stop()
    }
  }
}
