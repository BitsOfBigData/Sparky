"""8 tests covering Python UDF, Pandas UDF, broadcast watchlist, Delta updates, and Kafka fraud alerts."""

from __future__ import annotations

import json
from ledger.pipeline import freeze_high_risk_accounts, run_kafka_payments_stream

from .conftest import event_json, seed_customers


def test_python_udf_computes_risk_score_from_amount_and_country(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p-low", "a1", 5_000, country="US"), key="p-low")
    sparky_kafka.send("payments-in", event_json("p-med", "a1", 150_000, country="US"), key="p-med")
    sparky_kafka.send("payments-in", event_json("p-high", "a1", 150_000, country="NG"), key="p-high")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, alert_topic=None)

    scores = {r.payment_id: r.risk_score for r in spark.read.format("delta").load(paths.payments).collect()}
    assert scores == {"p-low": 0, "p-med": 40, "p-high": 80}


def test_pandas_udf_computes_batch_velocity_ratio(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 10_000), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a2", 30_000), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, alert_topic=None)

    ratios = {r.payment_id: r.velocity for r in spark.read.format("delta").load(paths.payments).collect()}
    assert ratios == {"p1": 0.5, "p2": 1.5}


def test_high_risk_payment_emits_alert_to_kafka_topic(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.create_topic("fraud-alerts")
    sparky_kafka.send("payments-in", event_json("p-risky", "a1", 600_000, country="XX"), key="p-risky")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    records = sparky_kafka.read_records("fraud-alerts")
    assert len(records) == 1
    assert records[0].key == "p-risky"
    payload = json.loads(records[0].value)
    assert payload["payment_id"] == "p-risky"
    assert payload["risk_score"] == 100


def test_low_risk_payments_produce_no_fraud_alerts(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.create_topic("fraud-alerts")
    sparky_kafka.send("payments-in", event_json("p-safe", "a1", 2_000, country="US"), key="p-safe")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    assert sparky_kafka.read_records("fraud-alerts") == []


def test_custom_risk_threshold_controls_alert_emission(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.create_topic("fraud-alerts")
    sparky_kafka.send("payments-in", event_json("p-med", "a1", 150_000, country="US"), key="p-med")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, risk_threshold=30)

    assert len(sparky_kafka.read_records("fraud-alerts")) == 1


def test_broadcast_watchlist_forces_max_risk_and_alert(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.create_topic("fraud-alerts")
    sparky_kafka.send("payments-in", event_json("p-small", "a-watch", 500, country="US"), key="p-small")
    run_kafka_payments_stream(
        spark,
        sparky_kafka.bootstrap_servers,
        "payments-in",
        paths,
        watchlist_accounts=["a-watch"],
    )

    row = spark.read.format("delta").load(paths.payments).collect()[0]
    assert row.risk_score == 100
    assert len(sparky_kafka.read_records("fraud-alerts")) == 1


def test_freeze_high_risk_accounts_updates_customers_delta_table(spark, sparky_kafka, paths):
    seed_customers(spark, paths, [("a-bad", "STANDARD", False), ("a-good", "STANDARD", False)])
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a-bad", 600_000, country="NG"), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a-good", 1_000, country="US"), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, alert_topic=None)

    freeze_high_risk_accounts(spark, paths, risk_threshold=80)
    frozen = {r.account_id: r.frozen for r in spark.read.format("delta").load(paths.customers).collect()}
    assert frozen == {"a-bad": True, "a-good": False}


def test_alerts_accumulate_across_multiple_microbatches(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.create_topic("fraud-alerts")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 600_000, country="NG", event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    sparky_kafka.send("payments-in", event_json("p2", "a2", 600_000, country="XX", event_ts=200), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    keys = sorted(r.key for r in sparky_kafka.read_records("fraud-alerts"))
    assert keys == ["p1", "p2"]
