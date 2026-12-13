package com.bitsofbigdata.sparky.orderlakehouse

import java.math.{BigDecimal => JBigDecimal}
import java.sql.Date

import org.apache.spark.sql.Row

class OrderLifecycleSpec extends OrderLakehouseSuite {

  test("order progresses CREATED -> PAID -> SHIPPED across micro-batches") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-01-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "CREATED", "120.50", "2026-01-10", "2026-01-10T09:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.orders().select("order_id", "status", "customer_tier"),
        Row("o1", "PENDING", "GOLD"))

      lh.sendOrder("o1", "c1", "PAID", "120.50", "2026-01-10", "2026-01-10T09:05:00Z")
      lh.runBatch()
      assertRowsEqual(lh.orders().select("order_id", "status"), Row("o1", "PAID"))

      lh.sendOrder("o1", "c1", "SHIPPED", "120.50", "2026-01-10", "2026-01-10T10:00:00Z")
      lh.runBatch()
      assertRowsEqual(lh.orders().select("order_id", "status"), Row("o1", "SHIPPED"))

      assertRowsEqual(
        lh.orderEvents().select("order_id", "event_type"),
        Row("o1", "CREATED"), Row("o1", "PAID"), Row("o1", "SHIPPED"))
    }
  }

  test("out-of-order stale order event does not overwrite newer status") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "SILVER", "us", "2026-02-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "SHIPPED", "80.00", "2026-02-05", "2026-02-05T14:00:00Z")
      lh.runBatch()

      lh.sendOrder("o1", "c1", "PAID", "80.00", "2026-02-05", "2026-02-05T12:00:00Z")
      lh.runBatch()

      assertRowsEqual(lh.orders().select("order_id", "status"), Row("o1", "SHIPPED"))
    }
  }

  test("PURGE event deletes matching order from partitioned Iceberg table") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-02-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "CREATED", "10.00", "2026-02-10", "2026-02-10T08:00:00Z")
      lh.sendOrder("o2", "c1", "PAID", "25.00", "2026-02-10", "2026-02-10T08:05:00Z")
      lh.runBatch()

      lh.sendPurge("o1", "2026-02-10T09:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.orders().select("order_id", "status", "amount"),
        Row("o2", "PAID", new JBigDecimal("25.00")))
    }
  }

  test("orders span multiple regions and months (Iceberg hidden partitioning)") {
    withLakehouse { lh =>
      lh.sendCustomer("c_eu", "GOLD", "eu", "2026-01-01T00:00:00Z")
      lh.sendCustomer("c_us", "SILVER", "us", "2026-01-01T00:00:00Z")
      lh.sendOrder("o1", "c_eu", "PAID", "100.00", "2026-01-15", "2026-01-15T10:00:00Z")
      lh.sendOrder("o2", "c_eu", "PAID", "200.00", "2026-03-20", "2026-03-20T10:00:00Z")
      lh.sendOrder("o3", "c_us", "CREATED", "50.00", "2026-03-20", "2026-03-20T11:00:00Z")
      lh.runBatch()

      val marchEu = lh.orders().filter("region = 'eu' AND order_date >= DATE '2026-03-01'")
        .select("order_id", "region", "order_date", "amount")
      assertRowsEqual(marchEu, Row("o2", "eu", Date.valueOf("2026-03-20"), new JBigDecimal("200.00")))
    }
  }

  test("customer created and order placed in the same micro-batch enrich cleanly") {
    withLakehouse { lh =>
      lh.sendCustomer("c9", "PLATINUM", "apac", "2026-04-01T08:00:00Z")
      lh.sendOrder("o9", "c9", "CREATED", "999.99", "2026-04-01", "2026-04-01T08:01:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.orders().select("order_id", "customer_id", "customer_tier", "region", "status"),
        Row("o9", "c9", "PLATINUM", "apac", "PENDING"))
    }
  }

  test("multiple events for the same order in one batch keep final status and all audit events") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "SILVER", "eu", "2026-04-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "CREATED", "40.00", "2026-04-02", "2026-04-02T10:00:00Z")
      lh.sendOrder("o1", "c1", "PAID", "40.00", "2026-04-02", "2026-04-02T10:05:00Z")
      lh.sendOrder("o1", "c1", "CANCELLED", "40.00", "2026-04-02", "2026-04-02T10:10:00Z")
      lh.runBatch()

      assertRowsEqual(lh.orders().select("order_id", "status"), Row("o1", "CANCELLED"))
      assert(lh.orderEvents().count() == 3)
    }
  }

  test("re-running AvailableNow with no new Kafka records is a no-op") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-04-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "PAID", "75.00", "2026-04-05", "2026-04-05T10:00:00Z")
      lh.runBatch()
      lh.runBatch()

      assertRowsEqual(lh.orders().select("order_id", "status"), Row("o1", "PAID"))
      assert(lh.orderEvents().count() == 1)
    }
  }
}
