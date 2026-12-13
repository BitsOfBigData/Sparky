package com.bitsofbigdata.sparky.orderlakehouse

import org.apache.spark.sql.types._

object OrderSchemas {

  val customerEventSchema: StructType = new StructType()
    .add("customer_id", StringType, nullable = true)
    .add("tier", StringType, nullable = true)
    .add("region", StringType, nullable = true)
    .add("updated_at", TimestampType, nullable = true)

  val orderEventSchema: StructType = new StructType()
    .add("order_id", StringType, nullable = true)
    .add("customer_id", StringType, nullable = true)
    .add("event_type", StringType, nullable = true) // CREATED | PAID | SHIPPED | CANCELLED | PURGE
    .add("amount", DecimalType(12, 2), nullable = true)
    .add("order_date", DateType, nullable = true)
    .add("updated_at", TimestampType, nullable = true)

  val ValidEventTypes: Set[String] = Set("CREATED", "PAID", "SHIPPED", "CANCELLED", "PURGE")
}
