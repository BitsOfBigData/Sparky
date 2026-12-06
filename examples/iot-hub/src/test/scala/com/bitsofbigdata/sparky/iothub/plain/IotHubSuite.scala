package com.bitsofbigdata.sparky.iothub
package plain

import java.time.Instant

import scala.collection.mutable.ArrayBuffer

import com.fasterxml.jackson.databind.JsonNode
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.{Args, LoneElement, ParallelTestExecution, Status}
import org.scalatest.funsuite.AnyFunSuite

/**
 * What the specs use: the session, paths, assertions and a hub to send to and run. Implemented on
 * their own (no shared code) by [[OriginalIotHubSuite]] (written without Sparky) and
 * [[SparkyIotHubSuite]] (the same with Sparky); the interface only lets [[IotHubSuite]] forward.
 */
trait IotHubTestApi {
  def spark: SparkSession

  /** A fresh location for a table or checkpoint. */
  def newPath(name: String): String

  /** `df` contains exactly `expected`, in any order. */
  def assertRows(df: DataFrame)(expected: Row*): Unit

  def readDelta(path: String): DataFrame

  /** Readings of the tests are a few hours old, so "now" never cuts the history window. */
  def t0: Instant
  def at(minutes: Int): Instant

  /** A fresh hub: own topics, tables and checkpoint. */
  def newHub(): TestHub

  def ts(json: JsonNode, field: String): Instant
}

/** A hub under test: send meters and readings, run the streaming query, look at its outputs. */
trait TestHub {
  def config: IotHubConfig
  def reports: ArrayBuffer[BatchReport]

  /** `updatedAt` default: `at(0)`. */
  def meter(number: String, location: String = "Gdansk", updatedAt: Instant = null, deviceId: String = null,
      meterType: String = "electricity", ingressAt: Instant = null): Unit
  def reading(number: String, timestamp: Instant, value: Double, unit: String = "kWh", ingressAt: Instant = null): Unit
  def sendDevice(key: String, json: String, ingressAt: Instant = null): Unit
  def sendReading(key: String, json: String, ingressAt: Instant = null): Unit

  /** Runs the streaming query until everything sent so far is processed; returns this run's reports. */
  def run(): Seq[BatchReport]
  /** One run that must have produced exactly one non-empty batch. */
  def runBatch(): BatchReport

  def meters: DataFrame
  def readings: DataFrame
  def lastReadings: DataFrame
  def rejected: DataFrame
  /** Messages on the output topic, oldest first, as JSON. */
  def published: Seq[JsonNode]
  /** Messages on the error topic, oldest first, as JSON. */
  def errors: Seq[JsonNode]
  def lastReading(number: String): (Instant, Double, Int)
  /** (readingTimestamp, value, version) rows of a meter in `readings`, ordered. */
  def versions(number: String): Seq[(Instant, Double, Int)]
}

/**
 * The suite the specs extend. It forwards to [[OriginalIotHubSuite]] or [[SparkyIotHubSuite]],
 * chosen by the environment variable `IOT_HUB_SUITE` (`original` or `sparky`, default `sparky`):
 *
 * {{{
 *   sbt test                          # Sparky: in-memory Kafka, Sparky profile
 *   IOT_HUB_SUITE=original sbt test   # as written without Sparky: Kafka in Docker, plain Spark
 * }}}
 *
 * One choice per test JVM: the two set up different Spark sessions.
 *
 * Tests run concurrently: `ParallelTestExecution` gives every test its own suite instance (so its
 * own implementation, Spark session and hubs), and sbt runs the tests and suites in parallel
 * (`Test / testForkedParallel`; `IOT_HUB_PARALLEL=false` runs them one at a time). Nothing is shared
 * between tests but the SparkContext: each test has its own session (`newSession()`: own SQL conf,
 * own streaming queries), its own topics (in-memory: its own broker), tables and checkpoints.
 */
trait IotHubSuite extends AnyFunSuite with LoneElement with ParallelTestExecution with IotHubTestApi {

  private lazy val impl: IotHubTestApi = IotHubSuite.newImplementation()

  override def spark: SparkSession = impl.spark
  override def newPath(name: String): String = impl.newPath(name)
  override def assertRows(df: DataFrame)(expected: Row*): Unit = impl.assertRows(df)(expected: _*)
  override def readDelta(path: String): DataFrame = impl.readDelta(path)
  override def t0: Instant = impl.t0
  override def at(minutes: Int): Instant = impl.at(minutes)
  override def newHub(): TestHub = impl.newHub()
  override def ts(json: JsonNode, field: String): Instant = impl.ts(json, field)

  /** `IOT_HUB_PARALLEL=false`: no distributor, so `ParallelTestExecution` runs the suite's tests one at a time. */
  override def run(testName: Option[String], args: Args): Status =
    super.run(testName, if (IotHubSuite.parallel) args else args.copy(distributor = None))
}

object IotHubSuite {

  private val hubs = new java.util.concurrent.atomic.AtomicInteger()

  /** A number unique in the JVM, for the names of a hub's topics, tables and query. */
  def nextHub(): Int = hubs.incrementAndGet()

  val Variable = "IOT_HUB_SUITE"

  /** `IOT_HUB_PARALLEL=false` (read by build.sbt too) runs the tests one at a time. */
  val parallel: Boolean = !sys.env.get("IOT_HUB_PARALLEL").contains("false")

  lazy val selected: String = sys.env.getOrElse(Variable, "sparky").trim.toLowerCase

  def newImplementation(): IotHubTestApi = selected match {
    case "original" => new OriginalIotHubSuite {}
    case "sparky"   => new SparkyIotHubSuite {}
    case other      => throw new IllegalArgumentException(s"$Variable=$other: expected original or sparky")
  }
}
