package com.bitsofbigdata.sparky.kafka

import java.{util => ju}
import java.time.Duration

import com.bitsofbigdata.sparky.internal.JavaCompat._

import com.bitsofbigdata.sparky.{KafkaBroker, KafkaImage, SparkyExtensions}
import org.apache.kafka.clients.producer.ProducerRecord
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.DockerClientFactory

/**
 * Tests for `KafkaImage`, `KafkaTap`, `sendAll`, `sendInTransaction`, `inTransaction`,
 * `DockerKafkaLauncher`'s 3-tier Testcontainers resolution, and (when Docker is available) real
 * `SparkyExtensions.dockerKafka()` containers including the `GenericContainer` fallback.
 */
class DockerKafkaSpec extends AnyFunSuite {

  private def filteringClassLoader(blockedPrefixes: String*): ClassLoader =
    new ClassLoader(getClass.getClassLoader) {
      override def loadClass(name: String, resolve: Boolean): Class[_] = {
        if (blockedPrefixes.exists(name.startsWith)) throw new ClassNotFoundException(name)
        super.loadClass(name, resolve)
      }
    }

  private def exerciseBrokerApi(kafka: KafkaBroker): Unit = {
    kafka.createTopics("orders", "alerts", "late-topic")
    assert(kafka.topics().contains("orders"))
    assert(kafka.topics().contains("alerts"))

    // 1. Fast pipelined sendAll
    val metas = kafka.sendAll(
      new ProducerRecord[String, String]("orders", "k1", "v1"),
      new ProducerRecord[String, String]("orders", "k2", "v2")
    )
    assert(metas.size() == 2)
    assert(kafka.readStrings("orders").asScala == Seq("v1", "v2"))

    val mapMetas = kafka.sendAll("alerts", ju.Map.of("a1", "hot", "a2", "cold"))
    assert(mapMetas.size() == 2)
    assert(kafka.readStrings("alerts").asScala.toSet == Set("hot", "cold"))

    // 2. Atomic transactions: commit vs explicit abort vs exception rollback
    kafka.sendInTransaction(
      new ProducerRecord[String, String]("orders", "tx1", "committed-1"),
      new ProducerRecord[String, String]("orders", "tx2", "committed-2")
    )
    kafka.inTransaction { tx =>
      tx.send("orders", "aborted-k", "aborted-v")
      tx.abort()
    }
    intercept[RuntimeException] {
      kafka.inTransaction { tx =>
        tx.send("orders", "boom-k", "boom-v")
        throw new RuntimeException("boom")
      }
    }
    val committedValues = kafka.readStrings("orders").asScala
    assert(committedValues.contains("committed-1"))
    assert(committedValues.contains("committed-2"))
    assert(!committedValues.contains("aborted-v"))
    assert(!committedValues.contains("boom-v"))

    // 3. Background polling KafkaTap: fromBeginning + query + drain + awaitNone
    val tap = kafka.watch("orders")
    try {
      val seen = tap.awaitCount(4, Duration.ofSeconds(10))
      assert(seen.size() == 4)
      assert(tap.values("orders").asScala == Seq("v1", "v2", "committed-1", "committed-2"))
      assert(tap.byKey("tx1").asScala.map(_.value()) == Seq("committed-1"))
      assert(tap.where(r => r.value().startsWith("committed-")).size() == 2)

      val drained = tap.drain()
      assert(drained.size() == 4)
      assert(tap.count() == 0)
      tap.awaitNone(Duration.ofMillis(100))

      // Live arrival wakes awaitFirst immediately
      kafka.send("orders", "k-live", "live-payload")
      val live = tap.awaitFirst(r => "k-live" == r.key(), Duration.ofSeconds(5))
      assert(live.value() == "live-payload")
    } finally {
      tap.close()
    }

    // 4. fromLatest ignores existing records and sees only newly published ones
    val latestTap = kafka.watch().topics("orders").fromLatest().readCommitted().start()
    try {
      latestTap.awaitNone(Duration.ofMillis(100))
      kafka.send("orders", "k-after", "after-start")
      val rec = latestTap.awaitFirst(r => "k-after" == r.key(), Duration.ofSeconds(5))
      assert(rec.value() == "after-start")
      assert(latestTap.count() == 1)
    } finally {
      latestTap.close()
    }
  }

  test("KafkaImage presets and custom image factory") {
    assert(KafkaImage.NATIVE_3_8.image() == "apache/kafka-native:3.8.0")
    assert(KafkaImage.NATIVE_4_0.image() == "apache/kafka-native:4.0.0")
    assert(KafkaImage.JVM_4_0.image() == "apache/kafka:4.0.0")
    assert(KafkaImage.DEFAULT == KafkaImage.NATIVE_4_0)
    assert(KafkaImage.of("  my.reg/kafka:1.0  ").image() == "my.reg/kafka:1.0")
    intercept[IllegalArgumentException](KafkaImage.of("   "))
  }

  test("DockerKafkaLauncher 3-tier Testcontainers detection and readable error/warning messages") {
    assert(DockerKafkaLauncher.resolveBackend(getClass.getClassLoader) == "testcontainers-kafka")

    val onlyCore = filteringClassLoader("org.testcontainers.kafka.")
    assert(DockerKafkaLauncher.resolveBackend(onlyCore) == "testcontainers-generic")

    val none = filteringClassLoader("org.testcontainers.")
    assert(DockerKafkaLauncher.resolveBackend(none) == "none")

    val prev = Thread.currentThread().getContextClassLoader
    Thread.currentThread().setContextClassLoader(none)
    try {
      val err = intercept[IllegalStateException](SparkyExtensions.dockerKafka().start(KafkaImage.NATIVE_3_8))
      assert(err.getMessage.contains("testcontainers-kafka"), err.getMessage)
      assert(err.getMessage.contains("SparkyExtensions.InMemoryKafka"), err.getMessage)
      assert(err.getMessage.contains("connect(bootstrapServers)"), err.getMessage)
    } finally {
      Thread.currentThread().setContextClassLoader(prev)
    }
  }

  test("sendAll, transactions, and KafkaTap work identically on InMemoryKafka") {
    val broker = SparkyExtensions.InMemoryKafka.newBroker()
    try {
      exerciseBrokerApi(broker)
      // Watching a topic before it exists picks it up once created
      val lateTap = broker.watch("created-later")
      broker.createTopic("created-later")
      broker.send("created-later", "k", "hello")
      val rec = lateTap.awaitFirst(r => "hello" == r.value(), Duration.ofSeconds(5))
      assert(rec.key() == "k")
      // broker.close() closes active taps automatically
      broker.close()
    } finally {
      broker.close()
    }
  }

  test("SparkyExtensions.dockerKafka() starts pre-tuned apache/kafka-native container, supports connect(), batch, tx, and KafkaTap") {
    assume(DockerClientFactory.instance().isDockerAvailable, "Docker is not available")

    val kafka = SparkyExtensions.dockerKafka().start(KafkaImage.NATIVE_3_8)
    try {
      exerciseBrokerApi(kafka)

      // connect(bootstrapServers) wraps the same running broker without owning its container lifecycle
      val connected = SparkyExtensions.dockerKafka().connect(kafka.bootstrapServers)
      try {
        connected.send("orders", "k-conn", "from-connected")
        assert(connected.readStrings("orders").asScala.contains("from-connected"))
      } finally {
        connected.close()
      }
      // Underlying container is still alive after connected.close()
      assert(kafka.readStrings("orders").asScala.contains("from-connected"))
    } finally {
      kafka.close()
    }
  }

  test("GenericContainer fallback launcher boots apache/kafka-native when testcontainers-kafka is absent") {
    assume(DockerClientFactory.instance().isDockerAvailable, "Docker is not available")

    val cfg = DockerKafkaLaunchConfig(
      image = KafkaImage.NATIVE_3_8.image(),
      tmpfsEnabled = true,
      tmpfsSize = "128m",
      defaultPartitions = 1,
      extraEnv = Map.empty,
      startupTimeout = Some(Duration.ofSeconds(60)))
    val launched = GenericKafkaContainerLauncher.start(cfg)
    val broker = new RealKafkaBroker(launched.bootstrapServers, 1, launched.stop)
    try {
      broker.createTopics("fallback-topic")
      broker.send("fallback-topic", "k1", "v1")
      assert(broker.readStrings("fallback-topic").asScala == Seq("v1"))
    } finally {
      broker.close()
    }
  }
}
