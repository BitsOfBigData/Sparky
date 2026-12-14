"""10 tests covering Kafka streaming ingestion, validation, dead-letter routing, and FX conversion."""

from __future__ import annotations

from delta.tables import DeltaTable
from ledger.pipeline import run_kafka_payments_stream

from .conftest import event_json


def test_single_captured_payment_ingested_to_delta(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, "USD", "CAPTURED", 100), key="p1")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    rows = spark.read.format("delta").load(paths.payments).collect()
    assert len(rows) == 1
    assert (rows[0].payment_id, rows[0].usd_cents, rows[0].status) == ("p1", 5000, "CAPTURED")
    assert not DeltaTable.isDeltaTable(spark, paths.dead_letter)


def test_empty_kafka_topic_is_noop(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    assert not DeltaTable.isDeltaTable(spark, paths.payments)
    assert not DeltaTable.isDeltaTable(spark, paths.account_balances)


def test_deduplicates_same_payment_id_within_microbatch(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, "USD", "AUTHORIZED", 100), key="p1")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 5000, "USD", "CAPTURED", 200), key="p1")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    rows = spark.read.format("delta").load(paths.payments).collect()
    assert len(rows) == 1
    assert rows[0].status == "CAPTURED"


def test_malformed_json_routed_to_dead_letter(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", "{not-valid-json", key="bad")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 3000), key="p1")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    assert spark.read.format("delta").load(paths.payments).count() == 1
    dl = spark.read.format("delta").load(paths.dead_letter).collect()
    assert len(dl) == 1 and dl[0].reason == "MALFORMED_OR_MISSING_PAYMENT_ID"


def test_negative_and_zero_amounts_routed_to_dead_letter(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p-neg", "a1", -100), key="p-neg")
    sparky_kafka.send("payments-in", event_json("p-zero", "a1", 0), key="p-zero")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    assert not DeltaTable.isDeltaTable(spark, paths.payments)
    reasons = [r.reason for r in spark.read.format("delta").load(paths.dead_letter).collect()]
    assert reasons == ["INVALID_AMOUNT", "INVALID_AMOUNT"]


def test_missing_account_and_unsupported_currency_and_bad_status(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", None, 1000), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a1", 1000, currency="JPY"), key="p2")
    sparky_kafka.send("payments-in", event_json("p3", "a1", 1000, status="PENDING"), key="p3")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    reasons = {r.payment_id: r.reason for r in spark.read.format("delta").load(paths.dead_letter).collect()}
    assert reasons == {
        "p1": "MISSING_ACCOUNT_ID",
        "p2": "UNSUPPORTED_CURRENCY",
        "p3": "INVALID_STATUS",
    }


def test_multi_currency_normalization_in_stream(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p-eur", "a1", 10_000, "EUR"), key="p-eur")
    sparky_kafka.send("payments-in", event_json("p-gbp", "a1", 10_000, "GBP"), key="p-gbp")
    sparky_kafka.send("payments-in", event_json("p-pln", "a1", 10_000, "PLN"), key="p-pln")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    usd = {r.payment_id: r.usd_cents for r in spark.read.format("delta").load(paths.payments).collect()}
    assert usd == {"p-eur": 11_000, "p-gbp": 12_500, "p-pln": 2_500}


def test_multi_partition_kafka_topic_reads_all_partitions(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in", partitions=4)
    for i in range(12):
        sparky_kafka.send("payments-in", event_json(f"p{i}", f"a{i % 3}", 1000), key=f"k{i}")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    assert spark.read.format("delta").load(paths.payments).count() == 12


def test_checkpoint_resumes_across_three_micro_batches(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    for batch_idx in range(3):
        sparky_kafka.send("payments-in", event_json(f"p-{batch_idx}", "a1", 2000, event_ts=100 + batch_idx), key=f"p-{batch_idx}")
        run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)

    rows = spark.read.format("delta").load(paths.payments).orderBy("payment_id").collect()
    assert [r.payment_id for r in rows] == ["p-0", "p-1", "p-2"]
    assert [r.last_batch_id for r in rows] == [0, 1, 2]


def test_mixed_valid_and_invalid_batch_processes_independently(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p-ok-1", "a1", 4000), key="p-ok-1")
    sparky_kafka.send("payments-in", "corrupt", key="bad-1")
    sparky_kafka.send("payments-in", event_json("p-ok-2", "a2", 6000), key="p-ok-2")

    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths)
    assert spark.read.format("delta").load(paths.payments).count() == 2
    assert spark.read.format("delta").load(paths.dead_letter).count() == 1
