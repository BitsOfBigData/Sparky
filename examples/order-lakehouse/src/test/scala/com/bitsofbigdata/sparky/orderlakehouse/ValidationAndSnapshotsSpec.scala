package com.bitsofbigdata.sparky.orderlakehouse

import com.bitsofbigdata.sparky.testkit.IcebergTesting
import org.apache.spark.sql.Row

class ValidationAndSnapshotsSpec extends OrderLakehouseSuite {

  test("order for unknown customer goes to dead_letter without poisoning valid orders") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-06-01T00:00:00Z")
      lh.sendOrder("o_ok", "c1", "CREATED", "30.00", "2026-06-01", "2026-06-01T08:00:00Z")
      lh.sendOrder("o_bad", "missing", "CREATED", "30.00", "2026-06-01", "2026-06-01T08:01:00Z")
      lh.runBatch()

      assertRowsEqual(lh.orders().select("order_id"), Row("o_ok"))
      assertRowsEqual(lh.deadLetter().select("source_topic", "reason"), Row(lh.cfg.ordersTopic, "unknown_customer"))
    }
  }

  test("negative order amount is rejected to dead_letter") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "SILVER", "us", "2026-06-01T00:00:00Z")
      lh.sendOrder("o_neg", "c1", "CREATED", "-5.00", "2026-06-01", "2026-06-01T08:00:00Z")
      lh.runBatch()

      assert(lh.orders().isEmpty)
      assertRowsEqual(lh.deadLetter().select("reason"), Row("invalid_amount"))
    }
  }

  test("malformed JSON on either topic goes to dead_letter") {
    withLakehouse { lh =>
      lh.sendRaw(lh.cfg.customersTopic, "bad-c", "{not json")
      lh.sendRaw(lh.cfg.ordersTopic, "bad-o", """{"order_id": "o1"}""")
      lh.runBatch()

      assertRowsEqual(
        lh.deadLetter().select("source_topic", "reason"),
        Row(lh.cfg.customersTopic, "invalid_customer_payload"),
        Row(lh.cfg.ordersTopic, "malformed_order_payload"))
    }
  }

  test("unknown order event type is routed to dead_letter") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-06-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "TELEPORTED", "10.00", "2026-06-01", "2026-06-01T08:00:00Z")
      lh.runBatch()

      assert(lh.orders().isEmpty)
      assertRowsEqual(lh.deadLetter().select("reason"), Row("unknown_event_type"))
    }
  }

  test("Iceberg snapshot history records every commit and supports VERSION AS OF time travel") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-06-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "CREATED", "100.00", "2026-06-01", "2026-06-01T08:00:00Z")
      lh.runBatch()

      lh.sendOrder("o1", "c1", "PAID", "100.00", "2026-06-01", "2026-06-01T09:00:00Z")
      lh.runBatch()

      val snaps = IcebergTesting.icebergSnapshots(lh.spark, lh.cfg.ordersTable)
      assert(snaps.size == 2)

      val atFirst = lh.spark.sql(s"SELECT order_id, status FROM ${lh.cfg.ordersTable} VERSION AS OF ${snaps.head}")
      assertRowsEqual(atFirst, Row("o1", "PENDING"))

      val atLatest = lh.orders().select("order_id", "status")
      assertRowsEqual(atLatest, Row("o1", "PAID"))
    }
  }

  test("IcebergTesting helpers inspect operations and snapshot summaries") {
    withLakehouse { lh =>
      lh.sendCustomer("c1", "GOLD", "eu", "2026-06-01T00:00:00Z")
      lh.sendOrder("o1", "c1", "CREATED", "10.00", "2026-06-01", "2026-06-01T08:00:00Z")
      lh.runBatch()
      lh.sendOrder("o2", "c1", "PAID", "20.00", "2026-06-01", "2026-06-01T09:00:00Z")
      lh.runBatch()

      val ops = IcebergTesting.icebergOperations(lh.spark, lh.cfg.orderEventsTable)
      assert(ops == Seq("append", "append"))
      val summary = IcebergTesting.lastSnapshotSummary(lh.spark, lh.cfg.orderEventsTable)
      assert(summary.get("total-records").contains("2"))
    }
  }
}
