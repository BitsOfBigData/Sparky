package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import java.nio.charset.StandardCharsets
import java.time.{Instant, Duration => JDuration}
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import com.bitsofbigdata.sparky.SparkyExtensions
import com.bitsofbigdata.sparky.testkit.{DataFrameAssertions, DeltaTesting, Isolation, SparkyTestSession, TestPaths}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringDeserializer}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.{Args, BeforeAndAfterEach, ParallelTestExecution, Status}
import org.scalatest.funsuite.AnyFunSuite

/**
 * Integration tests of the hub: real Kafka (testcontainers), real Delta tables, the streaming
 * query run with `Trigger.AvailableNow`. Every test gets its own topics, tables and checkpoint.
 *
 * Built on sparky-testkit's helpers, each picked on its own:
 *  - `SparkyTestSession`: the session, profile switchable with `-Dsparky.profile` (`stock` too);
 *  - `TestPaths`: fresh paths, local or S3 (`-Dsparky.storage=s3`);
 *  - `DataFrameAssertions`: row comparison with a readable diff;
 *  - `DeltaTesting`: reading Delta tables;
 *  - `Isolation`: undo what a test did to the shared session, through ScalaTest's own hooks.
 */
trait IotHubSuite extends AnyFunSuite with BeforeAndAfterEach with ParallelTestExecution with org.scalatest.LoneElement {

  /**
   * A session of its own per test (`ParallelTestExecution`: one suite instance per test, tests run
   * concurrently), on the JVM's one SparkContext from `SparkyTestSession`.
   */
  protected lazy val spark: SparkSession = SparkyTestSession.getOrCreate().newSession()

  /** A fresh location for a table or checkpoint. */
  protected def newPath(name: String): String = TestPaths.newPath(name)

  /** `df` contains exactly `expected`, in any order. */
  protected def assertRows(df: DataFrame)(expected: Row*): Unit = DataFrameAssertions.assertRows(df)(expected: _*)

  protected def readDelta(path: String): DataFrame = DeltaTesting.readDelta(spark, path)

  private var snapshot: Isolation.Snapshot = _

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    // Conf and streams are the test's own session's; the cache and the catalog are shared by all
    // sessions, so clearing them would hit tests running at the same time.
    snapshot = Isolation.snapshot(spark, Isolation.Options(clearCaches = false, dropCatalogObjects = false))
  }

  override protected def afterEach(): Unit =
    try super.afterEach()
    finally snapshot.restore()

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
    val prefix = s"${getClass.getSimpleName.toLowerCase}-${System.nanoTime()}-$n"
    // Sparky's in-memory Kafka, a broker per hub: input, output and error topics, shared with no
    // other test. The job's format("kafka") reaches it through kafka.bootstrap.servers; no Docker.
    val broker = SparkyExtensions.InMemoryKafka.newBroker()
    val config = IotHubConfig(
      bootstrapServers = broker.bootstrapServers,
      devicesTopic = s"$prefix-devices",
      readingsTopic = s"$prefix-readings",
      outputTopic = s"$prefix-readings-versioned",
      basePath = newPath("iot"),
      checkpointPath = newPath("checkpoint"),
      appId = prefix, // query name and Delta txnAppId: unique, hubs run at the same time
      trigger = Trigger.AvailableNow(),
      errorsTopic = s"$prefix-errors",
      errorProducer = Some(ErrorTopic.producerFactory(broker.bootstrapServers)))
    Seq(config.devicesTopic, config.readingsTopic, config.outputTopic, config.errorsTopic).foreach(broker.createTopic)
    new Hub(config)
  }

  protected final class Hub(val config: IotHubConfig) {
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

    private lazy val producer =
      SparkyExtensions.InMemoryKafka.broker(config.bootstrapServers).createProducer(new ByteArraySerializer, new ByteArraySerializer)

    /** Sends `value` with an explicit record timestamp (the hub's ingress timestamp); stored when `send` returns. */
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
        .load()
        .orderBy("offset")
        .selectExpr("CAST(value AS STRING)")
        .collect().map(r => mapper.readTree(r.getString(0))).toSeq

    /** Messages on the error topic, oldest first, as JSON. */
    def errors: Seq[JsonNode] =
      SparkyExtensions.InMemoryKafka.broker(config.errorsCluster)
        .records(config.errorsTopic, new StringDeserializer, new StringDeserializer)
        .asScala.map(r => mapper.readTree(r.value)).toSeq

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

/**
 * The job's error producer: Sparky's in-memory Kafka, one broker per hub, so errors stay in the
 * test JVM and are read back with `records`, no consumer and no polling. The job's input and
 * output topics stay on the real broker.
 */
object ErrorTopic {

  /**
   * Runs on Spark's executors: Spark serializes this function (it captures only `props`), never a
   * producer. Executors of `local[*]` share the test JVM; the producer finds the hub's broker by
   * the `bootstrap.servers` in `props`.
   */
  def producerFactory(bootstrapServers: String): ErrorProducerFactory = {
    val props = ErrorProducerFactory.properties(bootstrapServers)
    () => SparkyExtensions.InMemoryKafka.createProducer[String, String](props)
  }
}

object IotHubSuite {
  /** Unique in the JVM: hubs of tests running at the same time get different names. */
  private[sparkytestkit] val hubs = new AtomicInteger()
}
