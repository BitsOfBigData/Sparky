package com.bitsofbigdata.sparky.iothub
package plain

import java.time.{Instant, Duration => JDuration}
import java.time.temporal.ChronoUnit
import java.nio.file.{Files, Path}
import java.util.Properties
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite

/**
 * Integration tests of the hub as a project without Sparky writes them: real Kafka
 * ([[KafkaTestCluster]], testcontainers), real Delta tables, plain Spark, the streaming query run
 * with `Trigger.AvailableNow`. Every test gets its own topics, tables and checkpoint.
 *
 * The job's error producer is its default, a real `KafkaProducer`. No Sparky code here;
 * [[SparkyIotHubSuite]] is the same with Sparky. Specs run on it with `IOT_HUB_SUITE=original`.
 */
trait OriginalIotHubSuite extends AnyFunSuite with LoneElement with IotHubTestApi {

  /** A session of its own per suite instance (per test under `ParallelTestExecution`), on the JVM's one SparkContext. */
  override lazy val spark: SparkSession = OriginalIotHubSuite.session.newSession()

  override def newPath(name: String): String = OriginalIotHubSuite.newPath(name)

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
    val config = IotHubConfig(
      bootstrapServers = KafkaTestCluster.bootstrapServers,
      devicesTopic = s"$prefix-devices",
      readingsTopic = s"$prefix-readings",
      outputTopic = s"$prefix-readings-versioned",
      basePath = newPath("iot"),
      checkpointPath = newPath("checkpoint"),
      appId = prefix, // query name and Delta txnAppId: unique, hubs run at the same time
      trigger = Trigger.AvailableNow(),
      kafkaOptions = KafkaTestCluster.consumerOptions,
      errorsTopic = s"$prefix-errors")
    KafkaTestCluster.createTopics(config.devicesTopic, config.readingsTopic, config.outputTopic, config.errorsTopic)
    new Hub(config)
  }

  private final class Hub(val config: IotHubConfig) extends TestHub {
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
      KafkaTestCluster.send(config.devicesTopic, key, json, Option(ingressAt).getOrElse(nextIngress()))

    def sendReading(key: String, json: String, ingressAt: Instant): Unit =
      KafkaTestCluster.send(config.readingsTopic, key, json, Option(ingressAt).getOrElse(nextIngress()))

    def run(): Seq[BatchReport] = {
      val before = reports.size
      val query = IotHub.start(spark, config, r => reports.synchronized(reports += r))
      query.awaitTermination()
      query.exception.foreach(e => throw e)
      reports.drop(before).toSeq
    }

    def runBatch(): BatchReport = {
      val nonEmpty = run().filter(r => r.meters + r.readings + r.rejected > 0)
      assert(nonEmpty.size == 1, s"expected one batch, got $nonEmpty")
      nonEmpty.head
    }

    def meters: DataFrame = readDelta(config.metersPath)
    def readings: DataFrame = readDelta(config.readingsPath)
    def lastReadings: DataFrame = readDelta(config.lastReadingPath)
    def rejected: DataFrame = readDelta(config.rejectedPath)

    def published: Seq[JsonNode] =
      spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrapServers)
        .option("subscribe", config.outputTopic)
        .option("startingOffsets", "earliest")
        .options(KafkaTestCluster.consumerOptions)
        .load()
        .orderBy("offset")
        .selectExpr("CAST(value AS STRING)")
        .collect().map(r => mapper.readTree(r.getString(0))).toSeq

    def errors: Seq[JsonNode] = OriginalIotHubSuite.readTopic(config.bootstrapServers, config.errorsTopic).map(mapper.readTree)

    def lastReading(number: String): (Instant, Double, Int) = {
      val r = lastReadings.where(s"meterNumber = '$number'").collect()
      assert(r.length == 1, s"last_reading of $number: ${r.toSeq}")
      (r.head.getAs[java.sql.Timestamp]("readingTimestamp").toInstant, r.head.getAs[Double]("value"), r.head.getAs[Int]("version"))
    }

    def versions(number: String): Seq[(Instant, Double, Int)] =
      readings.where(s"meterNumber = '$number'").orderBy("readingTimestamp", "version").collect().toSeq
        .map(r => (r.getAs[java.sql.Timestamp]("readingTimestamp").toInstant, r.getAs[Double]("value"), r.getAs[Int]("version")))
  }

  override def ts(json: JsonNode, field: String): Instant = Instant.parse(json.get(field).asText())
}

object OriginalIotHubSuite {

  /** One session for the whole test JVM. */
  lazy val session: SparkSession =
    SparkSession.builder()
      .master("local[*]")
      .appName("iot-hub-tests")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

  private lazy val tmp: Path = Files.createTempDirectory("iot-hub-tests-")
  private val counter = new AtomicInteger()

  def newPath(name: String): String = tmp.resolve(s"$name-${counter.incrementAndGet()}").toString

  /**
   * Every value on a one-partition topic, oldest first. A real consumer may need several polls,
   * so it polls until the end offset is reached.
   */
  def readTopic(bootstrapServers: String, topic: String): Seq[String] = {
    val props = new Properties()
    props.put("bootstrap.servers", bootstrapServers)
    props.put("key.deserializer", classOf[StringDeserializer].getName)
    props.put("value.deserializer", classOf[StringDeserializer].getName)
    val consumer = new KafkaConsumer[String, String](props)
    try {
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
