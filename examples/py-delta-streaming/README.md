# py-delta-streaming

`py-delta-streaming` is a Python (PySpark + `pytest`) payment and fraud ledger pipeline. It reads JSON payment events from Kafka (`payments-in`) or a JSON directory stream with `trigger(availableNow=True)`, validates and normalizes currencies to USD cents inside `foreachBatch(PaymentBatchProcessor.process_batch)`, computes risk scores with both a Python `@F.udf` and a Pandas `@F.pandas_udf` plus an optional broadcast watchlist, updates `account_balances` and the `payments` ledger state machine with Delta Lake `MERGE`, and writes high-risk alerts to Kafka (`fraud-alerts`).

The same suite also tests a Delta-to-Delta stream (`readStream.format("delta")` → `ledger_audit`), `DeltaTable.update()` for monthly fees, `DeltaTable.delete()` for zero-balance pruning and multi-table GDPR erasure, and Delta `.history()` / `versionAsOf` time travel. All 46 `pytest` tests use native Kafka in Docker.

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

46 sequential `pytest` integration tests across 5 modules under `examples/py-delta-streaming/tests/`. Every test runs inside `sparky.isolated(spark)` with unique topic names on the shared `sparky_kafka` broker.

| Module | Tests | What it covers |
|---|---:|---|
| `test_payment_ingestion.py` | 10 | Kafka ingestion, empty-topic no-op, in-batch dedup, dead-letter routing (corrupt JSON, negative/zero amounts, missing account, unsupported currency, invalid status), EUR/GBP/PLN FX normalization, 4-partition topic, 3-batch checkpoint resume, mixed valid + invalid batch |
| `test_state_transitions_merge.py` | 10 | `AUTHORIZED → CAPTURED → REFUNDED / VOIDED` state machine, stale `event_ts` rejected, partial refund deltas, mixed insert + update batch, idempotent replay, same-timestamp tie-breaking by status rank, Delta `.history()` and `versionAsOf` time travel |
| `test_account_balances.py` | 10 | Initial balance creation, multi-batch top-ups crossing VIP threshold, multi-customer aggregation, overdrawn flagging, VIP clearing on refund, `DeltaTable.delete()` zero-balance pruning, `DeltaTable.update()` monthly fees, customer dimension left join, SQL balance reconciliation |
| `test_fraud_udf_and_alerts.py` | 8 | Python `@F.udf` risk scoring, `@F.pandas_udf` velocity ratio, Kafka alert emission (`sparky_kafka.read_records`), custom risk threshold, broadcast watchlist inside `foreachBatch`, `freeze_high_risk_accounts` Delta `MERGE`, multi-batch alert accumulation |
| `test_streaming_patterns_and_isolation.py` | 8 | JSON directory file stream → `foreachBatch` Delta `MERGE`, Delta-to-Delta streaming → `ledger_audit`, multi-table GDPR `DELETE`, `sparky.with_conf`, `sparky.isolated` temp-view cleanup, isolated real topics, `sparky.assert_single_stage` |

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

### 2. Kafka in Docker

Tests share one native Kafka container per test process. Each test passes unique topic names to the application and uses a fresh checkpoint. Docker must be running. Pull `apache/kafka-native:4.0.0` before timing a run.

## Reproduce

Docker is required. From the repository root:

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
