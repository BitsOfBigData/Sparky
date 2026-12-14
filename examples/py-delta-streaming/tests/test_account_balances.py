"""10 tests covering Delta Lake account_balances aggregation, updates, deletes, and customer joins."""

from __future__ import annotations

from ledger.pipeline import (
    apply_monthly_fee,
    prune_zero_balance_accounts,
    run_kafka_payments_stream,
)

from .conftest import event_json, seed_customers


def test_initial_account_balance_from_single_capture(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 25_000, status="CAPTURED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    row = spark.read.format("delta").load(paths.account_balances).collect()[0]
    assert (row.account_id, row.balance_cents, row.tx_count, row.overdrawn, row.vip_eligible) == (
        "a1",
        25_000,
        1,
        False,
        False,
    )


def test_incremental_topup_across_two_microbatches(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 60_000, event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p2", "a1", 50_000, event_ts=200), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    row = spark.read.format("delta").load(paths.account_balances).collect()[0]
    assert (row.balance_cents, row.tx_count, row.vip_eligible) == (110_000, 2, True)


def test_multi_customer_aggregation_within_single_microbatch(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 1000, event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a1", 2000, event_ts=101), key="p2")
    sparky_kafka.send("payments-in", event_json("p3", "a2", 5000, event_ts=102), key="p3")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    bals = {r.account_id: r.balance_cents for r in spark.read.format("delta").load(paths.account_balances).collect()}
    assert bals == {"a1": 3000, "a2": 5000}


def test_refund_debits_balance_and_marks_overdrawn(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 4000, status="REFUNDED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    row = spark.read.format("delta").load(paths.account_balances).collect()[0]
    assert (row.balance_cents, row.overdrawn) == (-4000, True)


def test_vip_flag_clears_when_refund_drops_balance_below_threshold(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 120_000, status="CAPTURED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    assert spark.read.format("delta").load(paths.account_balances).collect()[0].vip_eligible is True

    sparky_kafka.send("payments-in", event_json("p2", "a1", 30_000, status="REFUNDED", event_ts=200), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    row = spark.read.format("delta").load(paths.account_balances).collect()[0]
    assert (row.balance_cents, row.vip_eligible) == (90_000, False)


def test_prune_zero_balance_accounts_deletes_only_zero_rows(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="AUTHORIZED", event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a2", 5000, status="CAPTURED", event_ts=100), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    prune_zero_balance_accounts(spark, paths)
    remaining = [r.account_id for r in spark.read.format("delta").load(paths.account_balances).collect()]
    assert remaining == ["a2"]


def test_monthly_fee_updates_standard_accounts_and_skips_vips(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a-std", 5000, event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a-vip", 150_000, event_ts=100), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    apply_monthly_fee(spark, 1500, paths)
    bals = {r.account_id: r.balance_cents for r in spark.read.format("delta").load(paths.account_balances).collect()}
    assert bals == {"a-std": 3500, "a-vip": 150_000}


def test_monthly_fee_can_push_low_balance_account_into_overdrawn(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 500, event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    apply_monthly_fee(spark, 1000, paths)
    row = spark.read.format("delta").load(paths.account_balances).collect()[0]
    assert (row.balance_cents, row.overdrawn) == (-500, True)


def test_customer_dimension_enrichment_joins_tier_and_frozen_flag(spark, sparky_kafka, paths):
    seed_customers(spark, paths, [("a1", "ENTERPRISE", False), ("a2", "PRO", True)])
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a2", 5000, event_ts=100), key="p2")
    sparky_kafka.send("payments-in", event_json("p3", "a3", 5000, event_ts=100), key="p3")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    meta = {
        r.payment_id: (r.customer_tier, r.account_frozen)
        for r in spark.read.format("delta").load(paths.payments).collect()
    }
    assert meta == {"p1": ("ENTERPRISE", False), "p2": ("PRO", True), "p3": ("STANDARD", False)}


def test_balance_reconciles_against_payments_ledger_across_batches(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 10_000, status="CAPTURED", event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a1", 5_000, status="AUTHORIZED", event_ts=100), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p2", "a1", 5_000, status="CAPTURED", event_ts=200), key="p2")
    sparky_kafka.send("payments-in", event_json("p3", "a1", 2_000, status="REFUNDED", event_ts=200), key="p3")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    bal = spark.read.format("delta").load(paths.account_balances).collect()[0].balance_cents
    ledger_sum = spark.sql(
        f"""
        SELECT SUM(CASE WHEN status = 'CAPTURED' THEN usd_cents
                        WHEN status = 'REFUNDED' THEN -usd_cents
                        ELSE 0 END) AS s
        FROM delta.`{paths.payments}`
        """
    ).collect()[0].s
    assert bal == ledger_sum == 13_000
