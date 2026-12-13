package com.bitsofbigdata.sparky.orderlakehouse

import org.apache.spark.sql.SparkSession

object Main {
  def main(args: Array[String]): Unit = {
    val cfg = OrderLakehouseConfig(
      bootstrapServers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
      customersTopic = sys.env.getOrElse("CUSTOMERS_TOPIC", "customers"),
      ordersTopic = sys.env.getOrElse("ORDERS_TOPIC", "orders"),
      checkpointLocation = sys.env.getOrElse("ORDER_LAKEHOUSE_CHECKPOINT", "/tmp/order-lakehouse-chk"),
      namespace = sys.env.getOrElse("ICEBERG_NAMESPACE", "default")
    )
    val spark = SparkSession.builder()
      .appName("order-lakehouse")
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
      .config("spark.sql.catalog.spark_catalog.type", "hadoop")
      .config("spark.sql.catalog.spark_catalog.warehouse", sys.env.getOrElse("ICEBERG_WAREHOUSE", "/tmp/order-lakehouse-wh"))
      .getOrCreate()
    try {
      OrderLakehouse.start(spark, cfg).awaitTermination()
    } finally {
      spark.stop()
    }
  }
}
