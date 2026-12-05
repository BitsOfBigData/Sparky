package com.bitsofbigdata.sparky.iothub
package plain

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.{Instant, Duration => JDuration}
import java.time.temporal.ChronoUnit
import java.util.Properties
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import com.bitsofbigdata.sparky.{SparkyComponents, SparkyExtensions, SparkyProfiles, SparkySession}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.producer.{Producer, ProducerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringDeserializer}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.funsuite.AnyFunSuite

/**
 * Integration tests of the hub: Kafka, real Delta tables, the streaming query run with
 * `Trigger.AvailableNow`. Every test gets its own topics, tables and checkpoint.
 *
 * [[OriginalIotHubSuite]] with Sparky: adopting Sparky changed only the marked
 * "Before Sparky / With Sparky" lines (the "before" lines are the original's) and added
 * `sparky-delta-lake` and `sparky-kafka` as test dependencies; no spec and no job code changed.
 * Specs run on it by default (`IOT_HUB_SUITE=sparky`, see [[IotHubSuite]]).
 *
 *  - [[TestSpark]]: `SparkySession` with a profile;
 *  - `newHub`: the broker address, an in-memory broker per hub
 *    (`SparkyExtensions.InMemoryKafka.newBroker()`). Spark's `format("kafka")` in the job and in
 *    `published` reaches it through `kafka.bootstrap.servers`; no Docker;
 *  - [[TestKafka]] (test producer, topic admin) and [[ErrorTopic]] (the job's error producer and its
 *    reader): clients created by our own code, from the same settings.
 */
trait SparkyIotHubSuite extends AnyFunSuite with org.scalatest.LoneElement with IotHubTestApi {

  /** A session of its own per suite instance (per test under `ParallelTestExecution`), on the JVM's one SparkContext. */
  override lazy val spark: SparkSession = TestSpark.session.newSession()

  override def newPath(name: String): String = TestSpark.newPath(name)

  override def assertRows(df: DataFrame)(expected: Row*): Unit = {
    val actual = df.collect().toSeq
    assert(actual.map(_.toString).sorted == expected.map(_.toString).sorted,
      s"rows differ\n  actual:   ${actual.mkString(", ")}\n  expected: ${expected.mkString(", ")}")
  }

  override def readDelta(path: String): DataFrame = spark.read.format("delta").load(path)

  private val mapper = new ObjectMapper()

  override val t0: Instant = Instant.now().truncatedTo(ChronoUnit.HOURS).minus(JDuration.ofHours(6))
  override def at(minutes: Int): Instant = t0.plus(JDuration.ofMinutes(minutes.toLong))

  override def newHub(): TestHub = {
    val n = IotHubSuite.nextHub()
    val prefix = s"${getClass.getSimpleName.toLowerCase}-${System.nanoTime()}-$n"
    val bootstrapServers =
      // Before Sparky:
      // KafkaTestCluster.bootstrapServers
      // With Sparky: an in-memory broker per hub, like a Kafka container of its own
      SparkyExtensions.InMemoryKafka.newBroker().bootstrapServers
    val config = IotHubConfig(
      bootstrapServers = bootstrapServers,
      devicesTopic = s"$prefix-devices",
      readingsTopic = s"$prefix-readings",
      outputTopic = s"$prefix-readings-versioned",
      basePath = newPath("iot"),
      checkpointPath = newPath("checkpoint"),
      appId = prefix, // query name and Delta txnAppId: unique, hubs run at the same time
      trigger = Trigger.AvailableNow(),
      // Before Sparky (shorter fetch waits of Spark's consumer on the real broker; nothing to wait for in memory):
      // kafkaOptions = KafkaTestCluster.consumerOptions,
      errorsTopic = s"$prefix-errors",
      errorProducer = Some(ErrorTopic.producerFactory(bootstrapServers)))
    TestKafka.createTopics(bootstrapServers, config.devicesTopic, config.readingsTopic, config.outputTopic)
    new Hub(config)
  }

  private final class Hub(val config: IotHubConfig) extends TestHub {
    private lazy val producer = TestKafka.producer(config.bootstrapServers)
    private var ingress = t0.plus(JDuration.ofHours(1))
    val reports: ArrayBuffer[BatchReport] = ArrayBuffer.empty

    /** Ingress timestamps increase with every message sent (unless given). */
    private def nextIngress(): Instant = { ingress = ingress.plusMillis(1000); ingress }

    def meter(number: String, location: String, updatedAt: Instant, deviceId: String, meterType: String, ingressAt: Instant): Unit =
      sendDevice(number, s"""{"meterNumber":"$number","deviceId":"${Option(deviceId).getOrElse(s"dev-$number")}",""" +
        s""""location":"$location","meterType":"$meterType","active":true,"updatedAt":"${Option(updatedAt).getOrElse(at(0))}"}""", ingressAt)

    def reading(number: String, timestamp: Instant, value: Double, unit: String, ingressAt: Instant): Unit =
      sendReading(number, s"""{"meterNumber":"$number","readingTimestamp":"$timestamp","value":$value,"unit":"$unit"}""", ingressAt)

    def sendDevice(key: String, json: String, ingressAt: Instant): Unit =
      send(config.devicesTopic, key, json, Option(ingressAt).getOrElse(nextIngress()))

    def sendReading(key: String, json: String, ingressAt: Instant): Unit =
      send(config.readingsTopic, key, json, Option(ingressAt).getOrElse(nextIngress()))

    /** Sends `value` with an explicit record timestamp (the hub's ingress timestamp) and waits for it. */
    private def send(topic: String, key: String, value: String, timestamp: Instant): Unit =
      producer.send(new ProducerRecord[Array[Byte], Array[Byte]](topic, null, timestamp.toEpochMilli,
        key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8))).get()

    /** Runs the streaming query until everything sent so far is processed; returns this run's reports. */
    def run(): Seq[BatchReport] = {
      val before = reports.size
      val query = IotHub.start(spark, config, r => reports.synchronized(reports += r))
      query.awaitTermination()
      query.exception.foreach(e => throw e)
      reports.drop(before).toSeq
    }

    /** One run that must have produced exactly one non-empty batch. */
    def runBatch(): BatchReport = {
      val nonEmpty = run().filter(r => r.meters + r.readings + r.rejected > 0)
      assert(nonEmpty.size == 1, s"expected one batch, got $nonEmpty")
      nonEmpty.head
    }

    def meters: DataFrame = readDelta(config.metersPath)
    def readings: DataFrame = readDelta(config.readingsPath)
    def lastReadings: DataFrame = readDelta(config.lastReadingPath)
    def rejected: DataFrame = readDelta(config.rejectedPath)

    /** Messages on the output topic, oldest first, as JSON. */
    def published: Seq[JsonNode] =
      spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrapServers)
        .option("subscribe", config.outputTopic)
        .option("startingOffsets", "earliest")
        // Before Sparky:
        // .options(KafkaTestCluster.consumerOptions)
        .load()
        .orderBy("offset")
        .selectExpr("CAST(value AS STRING)")
        .collect().map(r => mapper.readTree(r.getString(0))).toSeq

    /** Messages on the error topic, oldest first, as JSON. */
    def errors: Seq[JsonNode] =
      ErrorTopic.read(config.errorsCluster, config.errorsTopic).map(mapper.readTree)

    def lastReading(number: String): (Instant, Double, Int) = {
      val r = lastReadings.where(s"meterNumber = '$number'").collect()
      assert(r.length == 1, s"last_reading of $number: ${r.toSeq}")
      (r.head.getAs[java.sql.Timestamp]("readingTimestamp").toInstant, r.head.getAs[Double]("value"), r.head.getAs[Int]("version"))
    }

    /** (readingTimestamp, value, version) rows of a meter in `readings`, ordered. */
    def versions(number: String): Seq[(Instant, Double, Int)] =
      readings.where(s"meterNumber = '$number'").orderBy("readingTimestamp", "version").collect().toSeq
        .map(r => (r.getAs[java.sql.Timestamp]("readingTimestamp").toInstant, r.getAs[Double]("value"), r.getAs[Int]("version")))
  }

  override def ts(json: JsonNode, field: String): Instant = Instant.parse(json.get(field).asText())
}

/** One session for the whole test JVM. */
object TestSpark {

  lazy val session: SparkSession =
    // Before Sparky:
    // SparkSession.builder()
    //   .master("local[*]")
    // With Sparky:
    SparkySession.builder()
      .profile(SparkyProfiles.patchedEngine(SparkyComponents.DELTA_LAKE))
      .appName("iot-hub-tests")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

  private lazy val tmp: Path = Files.createTempDirectory("iot-hub-tests-")
  private val counter = new AtomicInteger()

  def newPath(name: String): String = tmp.resolve(s"$name-${counter.incrementAndGet()}").toString
}

/**
 * The job's error producer and a reader of the error topic, both built from the settings a real
 * client takes, with `bootstrap.servers` = the hub's errors cluster. Adopting Sparky's in-memory
 * Kafka changed only the marked lines here and in `newHub` (plus the `sparky-kafka` test
 * dependency): `SparkyExtensions.InMemoryKafka` picks the broker by `bootstrap.servers`, so the
 * errors stay in the test JVM, each hub on its own broker, while the job's input and output topics
 * stay on the real broker.
 */
object ErrorTopic {

  /**
   * Runs on Spark's executors: Spark serializes this function (it captures only `props`, a
   * `Properties`), never a producer. Executors of `local[*]` share the test JVM, so the producer
   * created there finds the hub's in-memory broker by the `bootstrap.servers` in `props`.
   */
  def producerFactory(bootstrapServers: String): ErrorProducerFactory = {
    val props = ErrorProducerFactory.properties(bootstrapServers)
    // Before Sparky:
    // () => new org.apache.kafka.clients.producer.KafkaProducer[String, String](props)
    // With Sparky:
    () => SparkyExtensions.InMemoryKafka.createProducer[String, String](props)
  }

  private def newConsumer(bootstrapServers: String): Consumer[String, String] = {
    val props = new Properties()
    props.put("bootstrap.servers", bootstrapServers)
    props.put("key.deserializer", classOf[StringDeserializer].getName)
    props.put("value.deserializer", classOf[StringDeserializer].getName)
    // Before Sparky:
    // new org.apache.kafka.clients.consumer.KafkaConsumer[String, String](props)
    // With Sparky:
    SparkyExtensions.InMemoryKafka.createConsumer[String, String](props)
  }

  /**
   * Every value on the (one-partition) topic, oldest first. Polls until the end offset is reached:
   * a real consumer may need several polls; the in-memory one returns everything on the first.
   */
  def read(bootstrapServers: String, topic: String): Seq[String] = {
    val consumer = newConsumer(bootstrapServers)
    try {
      if (consumer.partitionsFor(topic).isEmpty) return Seq.empty // nothing was ever sent
      val tp = new TopicPartition(topic, 0)
      consumer.assign(java.util.List.of(tp))
      consumer.seekToBeginning(java.util.List.of(tp))
      val end = consumer.endOffsets(java.util.List.of(tp)).get(tp)
      val values = ArrayBuffer.empty[String]
      val deadline = System.nanoTime() + JDuration.ofSeconds(30).toNanos
      while (consumer.position(tp) < end) {
        assert(System.nanoTime() < deadline, s"$topic: not at offset $end after 30 s")
        consumer.poll(JDuration.ofMillis(100)).forEach(r => values += r.value)
      }
      values.toSeq
    } finally consumer.close()
  }
}

/** The tests' own Kafka clients, created from the settings a real client takes. */
object TestKafka {

  private val producers = new ConcurrentHashMap[String, Producer[Array[Byte], Array[Byte]]]()

  /** One producer per broker address (thread-safe, shared by the hubs of that broker). */
  def producer(bootstrapServers: String): Producer[Array[Byte], Array[Byte]] =
    producers.computeIfAbsent(bootstrapServers, { _ =>
      val props = new Properties()
      props.put("bootstrap.servers", bootstrapServers)
      props.put("key.serializer", classOf[ByteArraySerializer].getName)
      props.put("value.serializer", classOf[ByteArraySerializer].getName)
      props.put("acks", "all")
      props.put("linger.ms", "0") // tests send one record at a time and wait for it
      // Before Sparky:
      // new org.apache.kafka.clients.producer.KafkaProducer[Array[Byte], Array[Byte]](props)
      // With Sparky: picks the in-memory broker by bootstrap.servers
      SparkyExtensions.InMemoryKafka.createProducer[Array[Byte], Array[Byte]](props)
    })

  def createTopics(bootstrapServers: String, names: String*): Unit = {
    val admin: Admin =
      // Before Sparky:
      // org.apache.kafka.clients.admin.AdminClient.create(java.util.Map.of[String, AnyRef]("bootstrap.servers", bootstrapServers))
      // With Sparky:
      SparkyExtensions.InMemoryKafka.broker(bootstrapServers).createAdmin()
    try admin.createTopics(names.map(n => new NewTopic(n, 1, 1.toShort)).asJava).all().get()
    finally admin.close()
  }
}
