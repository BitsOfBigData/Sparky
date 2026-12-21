package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import java.time.{Instant, Duration => JDuration}
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import com.bitsofbigdata.sparky.testkit.{DataFrameAssertions, DeltaTesting, ScopedKafka, SparkyTestContext, SparkyTestScope, StreamingTesting}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.{Args, ParallelTestExecution, Status}
import org.scalatest.funsuite.AnyFunSuite

/** One native Kafka container per JVM. Every invocation owns its topic names and checkpoint. */
trait IotHubSuite extends AnyFunSuite with ParallelTestExecution with org.scalatest.LoneElement {

  private var scope: SparkyTestScope = _
  protected def spark: SparkSession = scope.spark

  /** `df` contains exactly `expected`, in any order. */
  protected def assertRows(df: DataFrame)(expected: Row*): Unit = DataFrameAssertions.assertRows(df)(expected: _*)

  protected def readDelta(path: String): DataFrame = DeltaTesting.readDelta(spark, path)

  override protected def withFixture(test: NoArgTest): org.scalatest.Outcome =
    IotHubSuite.context.run(test.name) { current =>
      scope = current
      try {
        val result = super.withFixture(test)
        if (!result.isSucceeded) current.finish(failed = true)
        result
      }
      finally scope = null
    }

  /** `IOT_HUB_PARALLEL=false` (read by build.sbt too): no distributor, so the suite's tests run one at a time. */
  override def run(testName: Option[String], args: Args): Status =
    super.run(testName, if (sys.env.get("IOT_HUB_PARALLEL").contains("false")) args.copy(distributor = None) else args)

  private val mapper = new ObjectMapper()

  /** Readings of the tests are a few hours old, so "now" never cuts the history window. */
  protected val t0: Instant = Instant.now().truncatedTo(ChronoUnit.HOURS).minus(JDuration.ofHours(6))
  protected def at(minutes: Int): Instant = t0.plus(JDuration.ofMinutes(minutes.toLong))

  /** A fresh hub: own topics, tables and checkpoint. */
  protected def newHub(): Hub = {
    val n = IotHubSuite.hubs.incrementAndGet()
    val broker = scope.kafka
    val prefix = scope.name(s"hub$n")
    val names = broker.createTopics(List("devices", "readings", "readings-versioned", "errors")
      .map(label => s"hub$n-$label").asJava, 1)
    val config = IotHubConfig(
      bootstrapServers = broker.bootstrapServers,
      devicesTopic = names.get(0),
      readingsTopic = names.get(1),
      outputTopic = names.get(2),
      basePath = scope.newPath("iot"),
      checkpointPath = scope.newPath("checkpoint"),
      appId = prefix,
      trigger = Trigger.AvailableNow(),
      errorsTopic = names.get(3))
    new Hub(config, broker)
  }

  protected final class Hub(val config: IotHubConfig, broker: ScopedKafka) extends HubFixture {
    private var ingress = t0.plus(JDuration.ofHours(1))
    val reports: ArrayBuffer[BatchReport] = ArrayBuffer.empty

    /** Ingress timestamps increase with every message sent (unless given). */
    private def nextIngress(): Instant = { ingress = ingress.plusMillis(1000); ingress }

    def meter(number: String, location: String = "Gdansk", updatedAt: Instant = at(0), deviceId: String = null,
        meterType: String = "electricity", ingressAt: Instant = null): Unit =
      sendDevice(number, s"""{"meterNumber":"$number","deviceId":"${Option(deviceId).getOrElse(s"dev-$number")}",""" +
        s""""location":"$location","meterType":"$meterType","active":true,"updatedAt":"$updatedAt"}""", ingressAt)

    def reading(number: String, timestamp: Instant, value: Double, unit: String = "kWh", ingressAt: Instant = null): Unit =
      sendReading(number, s"""{"meterNumber":"$number","readingTimestamp":"$timestamp","value":$value,"unit":"$unit"}""", ingressAt)

    def sendDevice(key: String, json: String, ingressAt: Instant = null): Unit =
      send(config.devicesTopic, key, json, Option(ingressAt).getOrElse(nextIngress()))

    def sendReading(key: String, json: String, ingressAt: Instant = null): Unit =
      send(config.readingsTopic, key, json, Option(ingressAt).getOrElse(nextIngress()))

    /** Sends `value` with an explicit record timestamp (the hub's ingress timestamp); stored when `send` returns. */
    private def send(topic: String, key: String, value: String, timestamp: Instant): Unit =
      broker.send(topic, key, value, timestamp.toEpochMilli)

    /** Runs the streaming query until everything sent so far is processed; returns this run's reports. */
    def run(): Seq[BatchReport] = {
      val before = reports.size
      StreamingTesting.awaitQuery(IotHub.start(spark, config, r => reports.synchronized(reports += r)))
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
        .load()
        .orderBy("offset")
        .selectExpr("CAST(value AS STRING)")
        .collect().map(r => mapper.readTree(r.getString(0))).toSeq

    /** Messages on the error topic, oldest first, as JSON. */
    def errors: Seq[JsonNode] =
      broker.readStrings(config.errorsTopic).asScala.map(mapper.readTree).toSeq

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

  protected def ts(json: JsonNode, field: String): Instant = Instant.parse(json.get(field).asText())
}

object IotHubSuite {
  lazy val context: SparkyTestContext = {
    val builder = SparkyTestContext.builder().master("local[*]")
    sys.env.get("SPARKY_EXAMPLE_KAFKA").fold(builder.kafkaDocker())(builder.kafkaConnect).build()
  }

  /** Unique in the JVM: hubs of tests running at the same time get different names. */
  private[sparkytestkit] val hubs = new AtomicInteger()
}
