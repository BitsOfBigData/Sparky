package com.bitsofbigdata.sparky.orderlakehouse

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DecimalType

/**
 * Per-micro-batch processor:
 *  1. Parse & upsert `customers` (newest `updated_at` wins via Iceberg `MERGE INTO`);
 *  2. Parse, validate & enrich `orders` against `customers` (malformed/unknown/negative -> `dead_letter`);
 *  3. Apply `PURGE` events with `DELETE FROM orders`, and upsert active lifecycle events
 *     (`CREATED`, `PAID`, `SHIPPED`, `CANCELLED`) into partitioned `orders` via `MERGE INTO`;
 *  4. Append valid order events into `order_events`;
 *  5. Recompute `daily_revenue` (non-cancelled orders) and merge/delete affected `(region, order_date)` rows.
 */
object OrderBatchProcessor {

  def processBatch(batch: DataFrame, batchId: Long, cfg: OrderLakehouseConfig): Unit = {
    val spark = batch.sparkSession
    val records = batch.select(
      col("topic").cast("string").as("topic"),
      col("value").cast("string").as("raw_payload"),
      col("timestamp").as("received_at")
    ).collect()
    if (records.isEmpty) return

    val rows = records.toSeq
    import spark.implicits._
    val rawDf = rows.map(r => (r.getString(0), r.getString(1), r.getTimestamp(2)))
      .toDF("topic", "raw_payload", "received_at")

    val custRaw = rawDf.filter(col("topic") === lit(cfg.customersTopic))
    val ordRaw  = rawDf.filter(col("topic") === lit(cfg.ordersTopic))

    val viewSuffix = s"${cfg.tablePrefix}${batchId}_${System.nanoTime()}"
    processCustomers(spark, custRaw, cfg, viewSuffix)
    processOrders(spark, ordRaw, cfg, viewSuffix)
  }

  private def processCustomers(spark: SparkSession, custRaw: DataFrame, cfg: OrderLakehouseConfig, suffix: String): Unit = {
    val parsed = custRaw.withColumn("p", from_json(col("raw_payload"), OrderSchemas.customerEventSchema))
    val bad = parsed
      .filter(col("p").isNull || col("p.customer_id").isNull || col("p.tier").isNull || col("p.region").isNull || col("p.updated_at").isNull)
      .select(
        col("topic").as("source_topic"),
        col("raw_payload"),
        lit("invalid_customer_payload").as("reason"),
        col("received_at"))
    appendIfNonEmpty(bad, cfg.deadLetterTable)

    val valid = parsed
      .filter(col("p").isNotNull && col("p.customer_id").isNotNull && col("p.tier").isNotNull && col("p.region").isNotNull && col("p.updated_at").isNotNull)
      .select(
        col("p.customer_id").as("customer_id"),
        col("p.tier").as("tier"),
        col("p.region").as("region"),
        col("p.updated_at").as("updated_at"))
      .withColumn("_rn", row_number().over(Window.partitionBy("customer_id").orderBy(col("updated_at").desc)))
      .filter(col("_rn") === 1)
      .drop("_rn")

    if (!valid.isEmpty) {
      val view = s"cust_src_$suffix"
      valid.createOrReplaceTempView(view)
      spark.sql(
        s"""MERGE INTO ${cfg.customersTable} t USING $view s
           |ON t.customer_id = s.customer_id
           |WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET
           |  t.tier = s.tier,
           |  t.region = s.region,
           |  t.updated_at = s.updated_at
           |WHEN NOT MATCHED THEN INSERT (customer_id, tier, region, updated_at)
           |  VALUES (s.customer_id, s.tier, s.region, s.updated_at)""".stripMargin)
    }
  }

  private def processOrders(spark: SparkSession, ordRaw: DataFrame, cfg: OrderLakehouseConfig, suffix: String): Unit = {
    val parsed = ordRaw.withColumn("p", from_json(col("raw_payload"), OrderSchemas.orderEventSchema))

    val malformed = parsed
      .filter(col("p").isNull || col("p.order_id").isNull || col("p.event_type").isNull || col("p.updated_at").isNull)
      .select(
        col("topic").as("source_topic"),
        col("raw_payload"),
        lit("malformed_order_payload").as("reason"),
        col("received_at"))
    appendIfNonEmpty(malformed, cfg.deadLetterTable)

    val wellFormed = parsed
      .filter(col("p").isNotNull && col("p.order_id").isNotNull && col("p.event_type").isNotNull && col("p.updated_at").isNotNull)

    // Handle explicit PURGE events via Iceberg DELETE
    val purgeIds = wellFormed
      .filter(col("p.event_type") === lit("PURGE"))
      .select(col("p.order_id").as("order_id"))
      .distinct()
      .collect()
      .map(_.getString(0))

    val nonPurge = wellFormed.filter(col("p.event_type") =!= lit("PURGE"))
    val customers = spark.table(cfg.customersTable)
      .select(
        col("customer_id").as("c_customer_id"),
        col("tier").as("customer_tier"),
        col("region").as("region"))

    val joined = nonPurge.join(customers, col("p.customer_id") === col("c_customer_id"), "left")

    val invalidReason =
      when(!col("p.event_type").isin(OrderSchemas.ValidEventTypes.toSeq: _*), lit("unknown_event_type"))
        .when(col("p.customer_id").isNull || col("c_customer_id").isNull, lit("unknown_customer"))
        .when(col("p.amount").isNull || col("p.amount") < lit(0), lit("invalid_amount"))
        .when(col("p.order_date").isNull, lit("missing_order_date"))

    val rejected = joined
      .withColumn("reason", invalidReason)
      .filter(col("reason").isNotNull)
      .select(col("topic").as("source_topic"), col("raw_payload"), col("reason"), col("received_at"))
    appendIfNonEmpty(rejected, cfg.deadLetterTable)

    val validEvents = joined
      .filter(invalidReason.isNull)
      .select(
        col("p.order_id").as("order_id"),
        col("p.customer_id").as("customer_id"),
        col("customer_tier"),
        col("region"),
        col("p.event_type").as("event_type"),
        col("p.amount").as("amount"),
        col("p.order_date").as("order_date"),
        col("p.updated_at").as("updated_at"))

    val auditRows = validEvents.select(
      col("order_id"),
      col("event_type"),
      col("amount"),
      col("updated_at").as("event_time"))
    appendIfNonEmpty(auditRows, cfg.orderEventsTable)

    val latestPerOrder = validEvents
      .withColumn("_rn", row_number().over(Window.partitionBy("order_id").orderBy(col("updated_at").desc)))
      .filter(col("_rn") === 1)
      .select(
        col("order_id"),
        col("customer_id"),
        col("customer_tier"),
        col("region"),
        when(col("event_type") === lit("CREATED"), lit("PENDING")).otherwise(col("event_type")).as("status"),
        col("amount"),
        col("order_date"),
        col("updated_at"))

    var ordersChanged = false
    if (!latestPerOrder.isEmpty) {
      val view = s"ord_src_$suffix"
      latestPerOrder.createOrReplaceTempView(view)
      spark.sql(
        s"""MERGE INTO ${cfg.ordersTable} t USING $view s
           |ON t.order_id = s.order_id
           |WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET
           |  t.customer_id = s.customer_id,
           |  t.customer_tier = s.customer_tier,
           |  t.region = s.region,
           |  t.status = s.status,
           |  t.amount = s.amount,
           |  t.order_date = s.order_date,
           |  t.updated_at = s.updated_at
           |WHEN NOT MATCHED THEN INSERT (order_id, customer_id, customer_tier, region, status, amount, order_date, updated_at)
           |  VALUES (s.order_id, s.customer_id, s.customer_tier, s.region, s.status, s.amount, s.order_date, s.updated_at)""".stripMargin)
      ordersChanged = true
    }

    if (purgeIds.nonEmpty) {
      val escaped = purgeIds.map(id => s"'${id.replace("'", "''")}'").mkString(", ")
      spark.sql(s"DELETE FROM ${cfg.ordersTable} WHERE order_id IN ($escaped)")
      ordersChanged = true
    }

    if (ordersChanged) {
      refreshDailyRevenue(spark, cfg, suffix)
    }
  }

  private def refreshDailyRevenue(spark: SparkSession, cfg: OrderLakehouseConfig, suffix: String): Unit = {
    val activeRevenue = spark.table(cfg.ordersTable)
      .filter(col("status") =!= lit("CANCELLED"))
      .groupBy(col("region"), col("order_date"))
      .agg(
        count(lit(1)).as("order_count"),
        sum(col("amount")).cast(DecimalType(14, 2)).as("total_amount"))

    val view = s"rev_src_$suffix"
    activeRevenue.createOrReplaceTempView(view)
    spark.sql(
      s"""MERGE INTO ${cfg.dailyRevenueTable} t USING $view s
         |ON t.region = s.region AND t.order_date = s.order_date
         |WHEN MATCHED THEN UPDATE SET
         |  t.order_count = s.order_count,
         |  t.total_amount = s.total_amount
         |WHEN NOT MATCHED THEN INSERT (region, order_date, order_count, total_amount)
         |  VALUES (s.region, s.order_date, s.order_count, s.total_amount)
         |WHEN NOT MATCHED BY SOURCE THEN DELETE""".stripMargin)
  }

  private def appendIfNonEmpty(df: DataFrame, table: String): Unit =
    if (!df.isEmpty) df.writeTo(table).append()
}
