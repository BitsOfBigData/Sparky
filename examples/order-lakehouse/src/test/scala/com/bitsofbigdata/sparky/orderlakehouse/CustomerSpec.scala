package com.bitsofbigdata.sparky.orderlakehouse

import java.math.{BigDecimal => JBigDecimal}
import java.sql.Date

import org.apache.spark.sql.Row

class CustomerSpec extends OrderLakehouseSuite {

  test("inserts new customers across multiple regions") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "SILVER", "eu", "2026-03-01T10:00:00Z")
      lh.sendCustomer("c2", "GOLD", "us", "2026-03-01T10:01:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.customers().select("customer_id", "tier", "region"),
        Row("c1", "SILVER", "eu"),
        Row("c2", "GOLD", "us")
      )
    }
  }

  test("newer customer update overwrites tier and region via Iceberg MERGE") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "SILVER", "eu", "2026-03-01T10:00:00Z")
      lh.runBatch()

      lh.sendCustomer("c1", "PLATINUM", "us", "2026-03-02T12:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.customers().select("customer_id", "tier", "region"),
        Row("c1", "PLATINUM", "us")
      )
    }
  }

  test("out-of-order older customer update is ignored") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-03-05T10:00:00Z")
      lh.runBatch()

      lh.sendCustomer("c1", "BRONZE", "apac", "2026-03-01T08:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.customers().select("customer_id", "tier", "region"),
        Row("c1", "GOLD", "eu")
      )
    }
  }

  test("multiple updates for the same customer in one micro-batch keep the latest timestamp") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "BRONZE", "eu", "2026-03-01T09:00:00Z")
      lh.sendCustomer("c1", "GOLD", "eu", "2026-03-01T11:00:00Z")
      lh.sendCustomer("c1", "SILVER", "eu", "2026-03-01T10:00:00Z")
      lh.runBatch()

      lh.sendOrder("o1", "c1", "CREATED", "50.00", "2026-03-01", "2026-03-01T12:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.orders().select("order_id", "customer_tier", "amount", "order_date"),
        Row("o1", "GOLD", new JBigDecimal("50.00"), Date.valueOf("2026-03-01"))
      )
    }
  }
}
