package com.bitsofbigdata.sparky.iotanalytics

import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.Properties
import java.util.concurrent.atomic.AtomicInteger

import com.bitsofbigdata.sparky.{SparkyExtensions, SparkyProfiles, SparkySession}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.kafka.clients.producer.{Producer, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.{StreamingQueryProgress, Trigger}
import org.scalatest.funsuite.AnyFunSuite

/**
 * Integration tests of the job: Spark's own Kafka source and sink, the streaming query run with
 * `Trigger.AvailableNow`, the state in a fresh checkpoint per test.
 *
 * Written as a project without Sparky writes them, against Kafka in Docker. Adopting Sparky changed
 * the marked lines (session, broker address, test producer) and added `sparky-kafka` as a test
 * dependency: every test now gets its own in-memory broker, so suites run at the same time
 * (`testForkedParallel`) and no Docker is needed. The job's code did not change: Spark's
 * `format("kafka")` reaches the in-memory broker through `kafka.bootstrap.servers`.
 */
trait AnalyticsSuite extends AnyFunSuite with org.scalatest.LoneElement {

  protected lazy val spark: SparkSession = TestSpark.session

  private val counter = new AtomicInteger()
  private val mapper = new ObjectMapper()

  protected val t0: Instant = Instant.parse("2026-11-27T10:00:00Z")
  protected def at(minutes: Int): Instant = t0.plusSeconds(minutes * 60L)

  protected def newAnalytics(kafkaOptions: Map[String, String] = Map.empty): Analytics = {
    val name = s"${getClass.getSimpleName.toLowerCase}-${counter.incrementAndGet()}"
    val bootstrapServers =
      // Before Sparky:
      // KafkaTestCluster.bootstrapServers
      // With Sparky: an in-memory broker per test, like a Kafka container of its own
      SparkyExtensions.InMemoryKafka.newBroker().bootstrapServers
    new Analytics(IotAnalyticsConfig(
      bootstrapServers = bootstrapServers,
      readingsTopic = s"$name-readings",
      statsTopic = s"$name-meter-stats",
      checkpointPath = TestSpark.newPath(s"$name-checkpoint"),
      queryName = name,
      trigger = Trigger.AvailableNow(),
      kafkaOptions = kafkaOptions))
  }

  protected final class Analytics(val config: IotAnalyticsConfig) {
    private lazy val producer = TestKafka.producer(config.bootstrapServers)
    private var runs = 0

    def reading(meter: String, timestamp: Instant, value: Double, unit: String = "kWh"): Unit =
      send(meter, s"""{"meterNumber":"$meter","readingTimestamp":"$timestamp","value":$value,"unit":"$unit"}""")

    def send(key: String, json: String): Unit =
      producer.send(new ProducerRecord(config.readingsTopic, key, json)).get()

    /** Runs the query until everything sent so far is processed; returns its batches' progress. */
    def run(): Seq[StreamingQueryProgress] = {
      runs += 1
      val query = IotAnalytics.start(spark, config.copy(queryName = s"${config.queryName}-$runs"))
      query.awaitTermination()
      query.exception.foreach(e => throw e)
      query.recentProgress.filter(_.numInputRows > 0).toSeq
    }

    /** Messages on the stats topic, oldest first, read with Spark's batch Kafka source. */
    def published: Seq[JsonNode] =
      spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrapServers)
        .option("subscribe", config.statsTopic)
        .load()
        .orderBy("partition", "offset")
        .selectExpr("CAST(value AS STRING)")
        .collect().map(r => mapper.readTree(r.getString(0))).toSeq

    /** The newest stats of every meter. */
    def latest: Map[String, Stats] =
      published.map(Stats.of).groupBy(_.meter).map { case (m, all) => m -> all.last }
  }
}

/** The fields of a stats message the tests compare. */
final case class Stats(meter: String, readings: Long, min: Double, minAt: Instant, max: Double, maxAt: Instant,
    firstReadingAt: Instant, lastReadingAt: Instant)

object Stats {
  def of(j: JsonNode): Stats = {
    def ts(f: String) = Instant.parse(j.get(f).asText())
    Stats(j.get("meterNumber").asText(), j.get("readings").asLong(), j.get("min").asDouble(), ts("minAt"),
      j.get("max").asDouble(), ts("maxAt"), ts("firstReadingAt"), ts("lastReadingAt"))
  }
}

/** One session for the whole test JVM, shared by suites running at the same time. */
object TestSpark {

  lazy val session: SparkSession =
    // Before Sparky:
    // SparkSession.builder()
    //   .master("local[*]")
    // With Sparky:
    SparkySession.builder()
      .profile(SparkyProfiles.planRewrites())
      .appName("iot-analytics-tests")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

  private lazy val tmp: Path = Files.createTempDirectory("iot-analytics-tests-")

  def newPath(name: String): String = tmp.resolve(name).toString
}

/** The test producer, from the settings a `KafkaProducer` takes. */
object TestKafka {

  def producer(bootstrapServers: String): Producer[String, String] = {
    val props = new Properties()
    props.put("bootstrap.servers", bootstrapServers)
    props.put("key.serializer", classOf[StringSerializer].getName)
    props.put("value.serializer", classOf[StringSerializer].getName)
    // Before Sparky:
    // new org.apache.kafka.clients.producer.KafkaProducer[String, String](props)
    // With Sparky: picks the in-memory broker by bootstrap.servers
    SparkyExtensions.InMemoryKafka.createProducer[String, String](props)
  }
}
