package com.bitsofbigdata.sparky.orderlakehouse

/**
 * Runtime configuration for the Order Lakehouse streaming pipeline.
 * Each test instance gets its own Kafka broker, checkpoint directory, and Iceberg table prefix
 * (e.g. a dedicated Iceberg namespace or unique table prefix) so tests run in parallel safely.
 */
final case class OrderLakehouseConfig(
    bootstrapServers: String,
    customersTopic: String = "customers",
    ordersTopic: String = "orders",
    checkpointLocation: String,
    namespace: String = "default",
    tablePrefix: String = "",
    queryName: String = "order-lakehouse",
    kafkaOptions: Map[String, String] = Map.empty) {

  private def qual(name: String): String = s"$namespace.${tablePrefix}$name"

  val customersTable: String    = qual("customers")
  val ordersTable: String       = qual("orders")
  val orderEventsTable: String  = qual("order_events")
  val dailyRevenueTable: String = qual("daily_revenue")
  val deadLetterTable: String   = qual("dead_letter")
}
