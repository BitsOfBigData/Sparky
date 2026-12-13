package com.bitsofbigdata.sparky.orderlakehouse

import org.apache.spark.sql.SparkSession

/** Creates the five Iceberg tables of the Order Lakehouse if they do not exist yet. */
object OrderTables {

  def ensureTables(spark: SparkSession, cfg: OrderLakehouseConfig): Unit = {
    if (cfg.namespace != "default") {
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ${cfg.namespace}")
    }
    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS ${cfg.customersTable} (
         |  customer_id STRING,
         |  tier        STRING,
         |  region      STRING,
         |  updated_at  TIMESTAMP
         |) USING iceberg""".stripMargin)

    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS ${cfg.ordersTable} (
         |  order_id      STRING,
         |  customer_id   STRING,
         |  customer_tier STRING,
         |  region        STRING,
         |  status        STRING,
         |  amount        DECIMAL(12, 2),
         |  order_date    DATE,
         |  updated_at    TIMESTAMP
         |) USING iceberg
         |PARTITIONED BY (region, months(order_date))""".stripMargin)

    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS ${cfg.orderEventsTable} (
         |  order_id   STRING,
         |  event_type STRING,
         |  amount     DECIMAL(12, 2),
         |  event_time TIMESTAMP
         |) USING iceberg""".stripMargin)

    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS ${cfg.dailyRevenueTable} (
         |  region       STRING,
         |  order_date   DATE,
         |  order_count  BIGINT,
         |  total_amount DECIMAL(14, 2)
         |) USING iceberg""".stripMargin)

    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS ${cfg.deadLetterTable} (
         |  source_topic STRING,
         |  raw_payload  STRING,
         |  reason       STRING,
         |  received_at  TIMESTAMP
         |) USING iceberg""".stripMargin)
  }
}
