package com.bitsofbigdata.sparky.orderlakehouse

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import com.bitsofbigdata.sparky.{KafkaBroker, Profile, ProfileLevel, SparkyComponents, SparkyExtensions, SparkyProfiles, SparkySession}
import com.bitsofbigdata.sparky.iceberg.IcebergConfGroups
import com.bitsofbigdata.sparky.testkit.{DataFrameAssertions, IcebergTesting, Isolation, TestPaths}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.{Args, ParallelTestExecution, Status}
import org.scalatest.funsuite.AnyFunSuite

/**
 * Shared test harness for `order-lakehouse`.
 *
 * Driven by:
 *  - `-Dsparky.profile=stock|singleNodeConfig|planRewrites|patchedEngine` (default `patchedEngine`)
 *  - `-Dorderlakehouse.icebergTuning=true|false` (default `true`; `false` strips Iceberg-specific
 *    groups from the Sparky profile so `just run-test-allprofiles` can compare standard `sparky-core`
 *    against `sparky-core` + `sparky-iceberg` on every profile).
 */
object OrderLakehouseSession {

  val profileName: String    = sys.props.getOrElse("sparky.profile", sys.env.getOrElse("SPARKY_PROFILE", "patchedEngine")).trim
  val icebergTuning: Boolean = !sys.props.get("orderlakehouse.icebergTuning").contains("false")
  val isStock: Boolean       = profileName.equalsIgnoreCase("stock")

  lazy val spark: SparkSession = {
    val wh = Files.createTempDirectory("order-lakehouse-wh-").toAbsolutePath.toString
    if (isStock) {
      SparkSession.builder()
        .master("local[*]")
        .appName("order-lakehouse-stock")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", wh)
        .config("spark.sql.extensions", IcebergConfGroups.IcebergExtension)
        .config("spark.sql.catalog.spark_catalog", IcebergConfGroups.IcebergSessionCatalog)
        .config("spark.sql.catalog.spark_catalog.type", "hadoop")
        .config("spark.sql.catalog.spark_catalog.warehouse", wh)
        .getOrCreate()
    } else {
      val level = ProfileLevel.fromName(profileName)
      val base: Profile = SparkyProfiles.of(level, SparkyComponents.ICEBERG)
      val effective: Profile =
        if (icebergTuning) base
        else {
          // Strip every Iceberg group except `iceberg-wiring` so standard sparky-core runs Iceberg untuned.
          val strip = base.groupNames.filter(g => g.startsWith("iceberg-") && g != IcebergConfGroups.wiring.name)
          base.without(strip: _*)
        }
      SparkySession.builder()
        .profile(effective)
        .appName(s"order-lakehouse-$profileName")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", wh)
        .getOrCreate()
    }
  }
}

final class LakehouseFixture(
    val spark: SparkSession,
    val kafka: KafkaBroker,
    val cfg: OrderLakehouseConfig) extends AutoCloseable {

  def sendCustomer(id: String, tier: String, region: String, updatedAt: String): Unit =
    kafka.send(cfg.customersTopic, id,
      s"""{"customer_id":"$id","tier":"$tier","region":"$region","updated_at":"$updatedAt"}""")

  def sendOrder(
      orderId: String,
      customerId: String,
      eventType: String,
      amount: String,
      orderDate: String,
      updatedAt: String): Unit =
    kafka.send(cfg.ordersTopic, orderId,
      s"""{"order_id":"$orderId","customer_id":"$customerId","event_type":"$eventType","amount":$amount,"order_date":"$orderDate","updated_at":"$updatedAt"}""")

  def sendPurge(orderId: String, updatedAt: String): Unit =
    kafka.send(cfg.ordersTopic, orderId,
      s"""{"order_id":"$orderId","event_type":"PURGE","updated_at":"$updatedAt"}""")

  def sendRaw(topic: String, key: String, payload: String): Unit =
    kafka.send(topic, key, payload)

  def runBatch(): Unit =
    OrderLakehouse.runAvailableNow(spark, cfg)

  private def maybeRefresh(table: String): Unit =
    if (OrderLakehouseSession.isStock || !OrderLakehouseSession.icebergTuning ||
        !OrderLakehouseSession.profileName.equalsIgnoreCase("patchedEngine")) {
      spark.sql(s"REFRESH TABLE $table")
    }

  def customers(): DataFrame    = { maybeRefresh(cfg.customersTable); IcebergTesting.readIceberg(spark, cfg.customersTable) }
  def orders(): DataFrame       = { maybeRefresh(cfg.ordersTable); IcebergTesting.readIceberg(spark, cfg.ordersTable) }
  def orderEvents(): DataFrame  = { maybeRefresh(cfg.orderEventsTable); IcebergTesting.readIceberg(spark, cfg.orderEventsTable) }
  def dailyRevenue(): DataFrame = { maybeRefresh(cfg.dailyRevenueTable); IcebergTesting.readIceberg(spark, cfg.dailyRevenueTable) }
  def deadLetter(): DataFrame   = { maybeRefresh(cfg.deadLetterTable); IcebergTesting.readIceberg(spark, cfg.deadLetterTable) }

  override def close(): Unit = kafka.close()
}

trait OrderLakehouseSuite extends AnyFunSuite with ParallelTestExecution {
  import DataFrameAssertions._

  private val seq = new AtomicInteger(0)

  override def run(testName: Option[String], args: Args): Status = {
    val effectiveArgs =
      if (sys.env.get("ORDER_LAKEHOUSE_PARALLEL").contains("false")) args.copy(distributor = None)
      else args
    super.run(testName, effectiveArgs)
  }

  protected def withLakehouse(body: LakehouseFixture => Unit): Unit = {
    val id = s"t${seq.incrementAndGet()}_${System.nanoTime() & 0xfffff}_"
    val session = OrderLakehouseSession.spark.newSession()
    val snap = Isolation.snapshot(session, Isolation.Options.Parallel)
    val kafka = SparkyExtensions.InMemoryKafka.newBroker()
    kafka.createTopic("customers")
    kafka.createTopic("orders")
    val cfg = OrderLakehouseConfig(
      bootstrapServers = kafka.bootstrapServers,
      checkpointLocation = TestPaths.newPath(s"chk-$id"),
      tablePrefix = id,
      queryName = s"order-lakehouse-$id"
    )
    val fixture = new LakehouseFixture(session, kafka, cfg)
    try body(fixture)
    finally {
      try fixture.close()
      finally snap.restore()
    }
  }

  protected def assertRowsEqual(df: DataFrame, expected: org.apache.spark.sql.Row*): Unit =
    assertRows(df)(expected: _*)
}
