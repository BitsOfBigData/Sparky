package com.bitsofbigdata.sparky.orderlakehouse

import java.math.{BigDecimal => JBigDecimal}
import java.sql.Date

import org.apache.spark.sql.Row

class RevenueSpec extends OrderLakehouseSuite {

  test("aggregates daily revenue per region and order_date") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-05-01T00:00:00Z")
      lh.sendCustomer("c2", "SILVER", "us", "2026-05-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "PAID", "100.25", "2026-05-01", "2026-05-01T09:00:00Z")
      lh.sendOrder("o2", "c1", "CREATED", "49.75", "2026-05-01", "2026-05-01T10:00:00Z")
      lh.sendOrder("o3", "c2", "PAID", "200.00", "2026-05-01", "2026-05-01T11:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.dailyRevenue(),
        Row("eu", Date.valueOf("2026-05-01"), 2L, new JBigDecimal("150.00")),
        Row("us", Date.valueOf("2026-05-01"), 1L, new JBigDecimal("200.00")))
    }
  }

  test("cancelled order is excluded from daily revenue on subsequent batch") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-05-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "PAID", "100.00", "2026-05-02", "2026-05-02T09:00:00Z")
      lh.sendOrder("o2", "c1", "PAID", "60.00", "2026-05-02", "2026-05-02T09:05:00Z")
      lh.runBatch()

      lh.sendOrder("o2", "c1", "CANCELLED", "60.00", "2026-05-02", "2026-05-02T10:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.dailyRevenue(),
        Row("eu", Date.valueOf("2026-05-02"), 1L, new JBigDecimal("100.00")))
    }
  }

  test("cancelling all orders of a day removes that day's row via WHEN NOT MATCHED BY SOURCE DELETE") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-05-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "CREATED", "55.00", "2026-05-03", "2026-05-03T08:00:00Z")
      lh.runBatch()
      assert(lh.dailyRevenue().count() == 1)

      lh.sendOrder("o1", "c1", "CANCELLED", "55.00", "2026-05-03", "2026-05-03T09:00:00Z")
      lh.runBatch()
      assert(lh.dailyRevenue().isEmpty)
    }
  }

  test("purging an order updates daily revenue accordingly") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "us", "2026-05-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "PAID", "80.00", "2026-05-04", "2026-05-04T08:00:00Z")
      lh.sendOrder("o2", "c1", "PAID", "20.00", "2026-05-04", "2026-05-04T08:05:00Z")
      lh.runBatch()

      lh.sendPurge("o2", "2026-05-04T09:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.dailyRevenue(),
        Row("us", Date.valueOf("2026-05-04"), 1L, new JBigDecimal("80.00")))
    }
  }

  test("incremental batches across different days keep untouched days intact") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-05-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "PAID", "10.00", "2026-05-01", "2026-05-01T08:00:00Z")
      lh.runBatch()

      lh.sendOrder("o2", "c1", "PAID", "25.00", "2026-05-02", "2026-05-02T08:00:00Z")
      lh.runBatch()

      lh.sendOrder("o3", "c1", "PAID", "15.00", "2026-05-01", "2026-05-01T09:00:00Z")
      lh.runBatch()

      assertRowsEqual(
        lh.dailyRevenue(),
        Row("eu", Date.valueOf("2026-05-01"), 2L, new JBigDecimal("25.00")),
        Row("eu", Date.valueOf("2026-05-02"), 1L, new JBigDecimal("25.00")))
    }
  }
}
