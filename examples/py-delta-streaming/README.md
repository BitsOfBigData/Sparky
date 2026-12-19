# py-delta-streaming

`py-delta-streaming` is a Python (PySpark + `pytest`) payment and fraud ledger pipeline. It reads JSON payment events from Kafka (`payments-in`) or a JSON directory stream with `trigger(availableNow=True)`, validates and normalizes currencies to USD cents inside `foreachBatch(PaymentBatchProcessor.process_batch)`, computes risk scores with both a Python `@F.udf` and a Pandas `@F.pandas_udf` plus an optional broadcast watchlist, updates `account_balances` and the `payments` ledger state machine with Delta Lake `MERGE`, and writes high-risk alerts to Kafka (`fraud-alerts`).

The same suite also tests a Delta-to-Delta stream (`readStream.format("delta")` → `ledger_audit`), `DeltaTable.update()` for monthly fees, `DeltaTable.delete()` for zero-balance pruning and multi-table GDPR erasure, and Delta `.history()` / `versionAsOf` time travel. All 46 `pytest` tests run without Docker on Sparky's in-memory Kafka stub across every profile, including `stock`.

## Pipeline

```text
py-delta-streaming  ·  PySpark foreachBatch  ·  Delta Lake + Kafka + UDFs

  Kafka "payments-in" (or JSON dir stream)
        │  readStream ... trigger(availableNow=True)
        v
  .foreachBatch(PaymentBatchProcessor.process_batch)
        │
        v
  from_json(PAYMENT_EVENT_SCHEMA) + FX to usd_cents + validate
        │
   ┌────┴──────────────────────────────┐
   v invalid rows                      v valid rows
  [side output]               Window(payment_id) dedup           [shuffle]
  [APPEND] dead_letter        + @F.udf compute_risk_score
                              + @F.pandas_udf velocity_ratio
                              + optional @F.udf on_watchlist (broadcast)
                                       │
                                       v
                              left join Delta "customers"        [shuffle]
                              left join Delta "payments"         [shuffle]
                              compute signed delta_cents
                                       │
              ┌────────────────────────┼───────────────────────┐
              v                        v                       v
  groupBy(account_id).agg()    [MERGE INTO] payments    filter(risk >= threshold)
  [shuffle]                    [shuffle]                to_json(struct(...))
        │                      (AUTHORIZED->CAPTURED           │
        v                       ->REFUNDED/VOIDED;             v
  [MERGE INTO] [shuffle]        stale event_ts ignored) Kafka "fraud-alerts"
  account_balances                                      [side output]
  (balance, overdrawn, vip)

  Additional batch & Delta-to-Delta pipelines in src/ledger/pipeline.py:
  - readStream.format("delta")("payments") -> foreachBatch -> [APPEND] ledger_audit
  - apply_monthly_fee()  -> [UPDATE] account_balances
  - prune_zero_balance() -> [DELETE] account_balances
  - freeze_high_risk()   -> distinct() [shuffle] -> [MERGE INTO] customers [shuffle]
  - erase_account_gdpr() -> [DELETE] payments, account_balances, customers

legend: [shuffle] stage boundary · [MERGE INTO]/[UPDATE]/[DELETE]/[APPEND] Delta writes
        [side output] alert or dead-letter sink
```

## What the tests cover

46 sequential `pytest` integration tests across 5 modules under `examples/py-delta-streaming/tests/`. Every test runs inside `sparky.isolated(spark)` with its own `sparky_kafka` in-memory broker.

| Module | Tests | What it covers |
|---|---:|---|
| `test_payment_ingestion.py` | 10 | Kafka ingestion, empty-topic no-op, in-batch dedup, dead-letter routing (corrupt JSON, negative/zero amounts, missing account, unsupported currency, invalid status), EUR/GBP/PLN FX normalization, 4-partition topic, 3-batch checkpoint resume, mixed valid + invalid batch |
| `test_state_transitions_merge.py` | 10 | `AUTHORIZED → CAPTURED → REFUNDED / VOIDED` state machine, stale `event_ts` rejected, partial refund deltas, mixed insert + update batch, idempotent replay, same-timestamp tie-breaking by status rank, Delta `.history()` and `versionAsOf` time travel |
| `test_account_balances.py` | 10 | Initial balance creation, multi-batch top-ups crossing VIP threshold, multi-customer aggregation, overdrawn flagging, VIP clearing on refund, `DeltaTable.delete()` zero-balance pruning, `DeltaTable.update()` monthly fees, customer dimension left join, SQL balance reconciliation |
| `test_fraud_udf_and_alerts.py` | 8 | Python `@F.udf` risk scoring, `@F.pandas_udf` velocity ratio, Kafka alert emission (`sparky_kafka.read_records`), custom risk threshold, broadcast watchlist inside `foreachBatch`, `freeze_high_risk_accounts` Delta `MERGE`, multi-batch alert accumulation |
| `test_streaming_patterns_and_isolation.py` | 8 | JSON directory file stream → `foreachBatch` Delta `MERGE`, Delta-to-Delta streaming → `ledger_audit`, multi-table GDPR `DELETE`, `sparky.with_conf`, `sparky.isolated` temp-view cleanup, two isolated `InMemoryKafka` brokers, `sparky.assert_single_stage` |

## Adopting Sparky

### 1. The session (required)

Swap `SparkSession.builder` for `SparkySession.builder` in `conftest.py` using `sparky.env_configured(...)` so `--sparky-profile` or `SPARKY_PROFILE` switches profiles from the command line, and wrap each test in `sparky.isolated(spark)`.

*File: `examples/py-delta-streaming/tests/conftest.py`*

Before:

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder
    .appName("py-delta-streaming")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
)
session = configure_spark_with_delta_pip(builder).getOrCreate()
```

After:

```python
import sparky_pyspark as sparky
from sparky_pyspark import SparkySession

session = (
    SparkySession.builder
    .appName("py-delta-streaming")
    .profile(sparky.env_configured(default="patchedEngine"), components=["delta"])
    .with_delta_pip()
    .with_kafka()
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
```

### 2. The Kafka address (optional, removes Docker)

Request `sparky-pyspark`'s built-in `sparky_kafka` pytest fixture instead of pointing tests at a Docker Kafka container.

*File: `examples/py-delta-streaming/tests/test_payment_ingestion.py`*

Before:

```python
bootstrap_servers = kafka_container.get_bootstrap_server()
```

After:

```python
def test_ingests_valid_payments(spark, sparky_kafka, tmp_path):
    bootstrap_servers = sparky_kafka.bootstrap_servers
```

Switch profiles on the command line without editing any file via `--sparky-profile=<stock|singleNodeConfig|planRewrites|patchedEngine>`.

## Benchmark

2026-12-14, 16-core Linux, JDK 21, Python 3.14, PySpark 4.2.0, `delta-spark==4.4.1`, `spark-sql-kafka-0-10_2.13:4.2.0`, warm Ivy cache. Single sequential `pytest` run per profile (no `pytest-xdist`). Total time includes ~8.5 s of JVM + Py4J + Ivy boot. Every profile — including `stock` (`local[1]`) — uses Sparky's in-memory Kafka stub, so the difference is engine and PySpark optimization only.

| Profile | Result | Pytest time | Speedup vs `stock` |
|---|---|---:|---:|
| `stock` (plain Spark + Delta) | 46 passed | 646.74 s (10 min 47 s) | 1.00× |
| `singleNodeConfig` | 46 passed | 145.88 s (2 min 26 s) | 4.43× |
| `planRewrites` | 46 passed | 80.06 s (1 min 20 s) | 8.08× |
| `patchedEngine` (`DELTA_LAKE`) | 46 passed | 45.00 s | 14.37× |

Structured Streaming disables AQE on stock Spark, so every micro-batch runs 200-partition shuffles and Delta's 50-partition snapshot reconstruction; Sparky also removes PySpark's per-stream worker spawning (`DrainPythonRule`), TCP Delayed ACK stalls (Unix Domain Sockets), and `PythonRDD` round-trips (`LocalRelation`).

## Reproduce

No Docker required. From the repository root:

```bash
sbt packageBin
python3 sparky-python/scripts/sync_jars.py
pip install -e ./sparky-python

pytest -v examples/py-delta-streaming/tests

# Compare profiles without changing code:
pytest -q --sparky-profile=stock examples/py-delta-streaming/tests
pytest -q --sparky-profile=singleNodeConfig examples/py-delta-streaming/tests
pytest -q --sparky-profile=planRewrites examples/py-delta-streaming/tests
pytest -q --sparky-profile=patchedEngine examples/py-delta-streaming/tests
```

## Source

Browse the complete project on GitHub: [examples/py-delta-streaming](https://github.com/BitsOfBigData/Sparky/tree/main/examples/py-delta-streaming).
