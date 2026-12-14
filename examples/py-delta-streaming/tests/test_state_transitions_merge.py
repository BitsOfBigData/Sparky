"""10 tests covering Delta Lake payment state machine transitions, MERGE semantics, and time travel."""

from __future__ import annotations

from delta.tables import DeltaTable
from ledger.pipeline import run_kafka_payments_stream

from .conftest import event_json


def test_authorized_to_captured_transition_via_merge(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="AUTHORIZED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="CAPTURED", event_ts=200), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    row = spark.read.format("delta").load(paths.payments).collect()[0]
    assert (row.status, row.event_ts) == ("CAPTURED", 200)


def test_captured_to_refunded_transition_via_merge(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 8000, status="CAPTURED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 8000, status="REFUNDED", event_ts=300), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    row = spark.read.format("delta").load(paths.payments).collect()[0]
    assert row.status == "REFUNDED"


def test_authorized_to_voided_leaves_zero_balance(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="AUTHORIZED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="VOIDED", event_ts=200), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    bal = spark.read.format("delta").load(paths.account_balances).collect()[0]
    assert bal.balance_cents == 0


def test_stale_event_timestamp_is_ignored_by_merge(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="CAPTURED", event_ts=500), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="AUTHORIZED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    row = spark.read.format("delta").load(paths.payments).collect()[0]
    assert (row.status, row.event_ts) == ("CAPTURED", 500)


def test_partial_refund_updates_amount_and_balance(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 10_000, status="CAPTURED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 3_000, status="REFUNDED", event_ts=200), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    bal = spark.read.format("delta").load(paths.account_balances).collect()[0]
    # Previous +10_000 replaced by -3_000 -> delta = -13_000 -> net balance = -3_000
    assert bal.balance_cents == -3_000


def test_mixed_insert_and_update_in_second_microbatch(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 4000, status="AUTHORIZED", event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a2", 6000, status="CAPTURED", event_ts=100), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 4000, status="CAPTURED", event_ts=200), key="p1")
    sparky_kafka.send("payments-in", event_json("p3", "a3", 9000, status="CAPTURED", event_ts=200), key="p3")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    statuses = {r.payment_id: r.status for r in spark.read.format("delta").load(paths.payments).collect()}
    assert statuses == {"p1": "CAPTURED", "p2": "CAPTURED", "p3": "CAPTURED"}


def test_idempotent_replay_of_identical_captured_event(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="CAPTURED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="CAPTURED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    assert spark.read.format("delta").load(paths.payments).count() == 1
    assert spark.read.format("delta").load(paths.account_balances).collect()[0].balance_cents == 5000


def test_same_timestamp_tie_breaker_prefers_higher_status_rank(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="AUTHORIZED", event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="REFUNDED", event_ts=100), key="p1")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="CAPTURED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    assert spark.read.format("delta").load(paths.payments).collect()[0].status == "REFUNDED"


def test_delta_history_records_each_foreach_batch_commit(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 1000, event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    sparky_kafka.send("payments-in", event_json("p2", "a2", 2000, event_ts=200), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    history = DeltaTable.forPath(spark, paths.payments).history().collect()
    assert len(history) == 2
    assert history[0].operation == "MERGE"


def test_delta_time_travel_reads_state_before_second_microbatch(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="AUTHORIZED", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, status="CAPTURED", event_ts=200), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    v0 = spark.read.format("delta").option("versionAsOf", 0).load(paths.payments).collect()[0]
    v1 = spark.read.format("delta").option("versionAsOf", 1).load(paths.payments).collect()[0]
    assert v0.status == "AUTHORIZED"
    assert v1.status == "CAPTURED"
