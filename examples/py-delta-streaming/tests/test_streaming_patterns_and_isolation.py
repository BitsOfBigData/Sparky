"""8 tests covering file streams, Delta-to-Delta streams, GDPR delete, isolation, and multi-broker tests."""

from __future__ import annotations

import sparky_pyspark as sparky
from sparky_pyspark import InMemoryKafka, SparkySession
from ledger.pipeline import (
    erase_account_gdpr,
    run_delta_to_audit_stream,
    run_file_payments_stream,
    run_kafka_payments_stream,
)

from .conftest import event_json, seed_customers


def test_file_json_stream_foreach_batch_to_delta(spark, paths, tmp_path):
    inbox = tmp_path / "json_inbox"
    inbox.mkdir()
    (inbox / "batch1.json").write_text(
        event_json("p1", "a1", 5000, event_ts=100) + "\n" + event_json("p2", "a2", 8000, event_ts=100) + "\n"
    )
    run_file_payments_stream(spark, str(inbox), paths)

    (inbox / "batch2.json").write_text(event_json("p1", "a1", 5000, status="REFUNDED", event_ts=200) + "\n")
    run_file_payments_stream(spark, str(inbox), paths)

    statuses = {r.payment_id: r.status for r in spark.read.format("delta").load(paths.payments).collect()}
    assert statuses == {"p1": "REFUNDED", "p2": "CAPTURED"}


def test_delta_to_delta_audit_stream_with_foreach_batch(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 4000, event_ts=100), key="p1")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, alert_topic=None)
    run_delta_to_audit_stream(spark, paths)

    sparky_kafka.send("payments-in", event_json("p2", "a2", 9000, event_ts=200), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, alert_topic=None)
    run_delta_to_audit_stream(spark, paths)

    audit_ids = sorted(r.payment_id for r in spark.read.format("delta").load(paths.ledger_audit).collect())
    assert "p1" in audit_ids and "p2" in audit_ids


def test_gdpr_erasure_deletes_account_across_all_delta_tables(spark, sparky_kafka, paths):
    seed_customers(spark, paths, [("a-erase", "STANDARD", False), ("a-keep", "STANDARD", False)])
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a-erase", 5000), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a-keep", 7000), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, alert_topic=None)

    erase_account_gdpr(spark, "a-erase", paths)
    assert [r.account_id for r in spark.read.format("delta").load(paths.payments).collect()] == ["a-keep"]
    assert [r.account_id for r in spark.read.format("delta").load(paths.account_balances).collect()] == ["a-keep"]
    assert [r.account_id for r in spark.read.format("delta").load(paths.customers).collect()] == ["a-keep"]


def test_with_conf_restores_runtime_setting_on_exit(spark):
    orig = spark.conf.get("spark.sql.ansi.enabled")
    with sparky.with_conf(spark, **{"spark.sql.ansi.enabled": "false"}):
        assert spark.conf.get("spark.sql.ansi.enabled") == "false"
    assert spark.conf.get("spark.sql.ansi.enabled") == orig


def test_isolated_drops_temp_views_between_tests_part1(spark):
    spark.createDataFrame([(1,)], ["v"]).createOrReplaceTempView("ephemeral_ledger_view")
    assert spark.catalog.tableExists("ephemeral_ledger_view")


def test_isolated_drops_temp_views_between_tests_part2(spark):
    assert not spark.catalog.tableExists("ephemeral_ledger_view")


def test_two_independent_kafka_brokers_do_not_leak_topics(spark, paths):
    with InMemoryKafka.new_broker(spark) as b1, InMemoryKafka.new_broker(spark) as b2:
        b1.create_topic("payments-in")
        b2.create_topic("payments-in")
        b1.send("payments-in", event_json("p-b1", "a1", 1000), key="p-b1")
        b2.send("payments-in", event_json("p-b2", "a2", 2000), key="p-b2")

        run_kafka_payments_stream(spark, b1.bootstrap_servers, "payments-in", paths, alert_topic=None)
        ids = [r.payment_id for r in spark.read.format("delta").load(paths.payments).collect()]
        assert ids == ["p-b1"]


def test_single_stage_assertion_on_delta_batch_aggregation(spark, sparky_kafka, paths):
    sparky_kafka.create_topic("payments-in")
    sparky_kafka.send("payments-in", event_json("p1", "a1", 4000), key="p1")
    sparky_kafka.send("payments-in", event_json("p2", "a1", 6000), key="p2")
    run_kafka_payments_stream(spark, sparky_kafka.bootstrap_servers, "payments-in", paths, alert_topic=None)

    with sparky.assert_single_stage(spark):
        total = spark.read.format("delta").load(paths.payments).groupBy("account_id").sum("usd_cents").collect()
    assert total[0][1] == 10_000
    assert SparkySession.profile_of(spark) in (None, "singleNodeConfig", "planRewrites", "patchedEngine")
