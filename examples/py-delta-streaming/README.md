# py-delta-streaming

**Structured Streaming + `foreachBatch` + Delta Lake + in-memory Kafka** example in Python (PySpark + `pytest`), tested across plain Spark (`stock`) and all three Sparky profiles (`singleNodeConfig`, `planRewrites`, `patchedEngine`).

## Workload

A real-time payment & fraud ledger pipeline reading JSON events from Kafka (or a JSON file stream / Delta stream) via `spark.readStream ... trigger(availableNow=True)` and executing multi-table Delta Lake ACID operations inside a Python `foreachBatch` callback (`PaymentBatchProcessor`):

```
Kafka "payments-in" (or JSON file stream)
  └─► foreachBatch(PaymentBatchProcessor.process_batch)
        1. Parse JSON, validate amount/currency/status, normalize FX to USD cents
             └─► bad rows ──► Delta append: dead_letter
        2. Deduplicate within micro-batch (Window)
           + Python @F.udf risk score + Pandas @F.pandas_udf velocity ratio
           + optional broadcast watchlist + optional customer dimension Delta join
        3. DeltaTable.merge() ──► account_balances (incremental balance, tx_count, overdrawn, vip_eligible)
        4. DeltaTable.merge() ──► payments ledger (state machine: AUTHORIZED → CAPTURED → REFUNDED / VOIDED,
                                                    ignoring stale event_ts)
        5. High-risk events ────► Kafka write: "fraud-alerts"

Additional Delta operations:
  • Delta-to-Delta streaming (`readStream.format("delta")`) via `foreachBatch` → `ledger_audit`
  • `DeltaTable.update()` (monthly fees, fraud account freeze)
  • `DeltaTable.delete()` (zero-balance pruning, multi-table GDPR erasure)
```

What the **46 `pytest` tests** across 5 modules exercise:

| Module | Tests | What it covers |
|---|---:|---|
| `tests/test_payment_ingestion.py` | 10 | Kafka ingestion, empty-topic no-op, in-batch dedup, dead-letter routing (corrupt JSON, negative/zero amounts, missing account, bad currency/status), FX normalization, 4-partition topic, 3-batch checkpoint resume |
| `tests/test_state_transitions_merge.py` | 10 | `AUTHORIZED → CAPTURED → REFUNDED / VOIDED` transitions, stale timestamp rejection, partial refund deltas, mixed insert+update micro-batches, idempotent replay, same-timestamp tie-breaking, Delta `.history()` and `versionAsOf` time travel |
| `tests/test_account_balances.py` | 10 | Initial balance creation, multi-batch top-ups, multi-customer batch aggregation, overdrawn flagging, VIP threshold transitions, `DeltaTable.delete()` pruning, `DeltaTable.update()` monthly fees, customer dimension join, ledger reconciliation |
| `tests/test_fraud_udf_and_alerts.py` | 8 | Python `@F.udf` risk scoring, `@F.pandas_udf` velocity ratio, Kafka alert emission (`sparky_kafka.read_records`), threshold tuning, Spark broadcast watchlist inside `foreachBatch`, fraud freeze `MERGE`, multi-batch alert accumulation |
| `tests/test_streaming_patterns_and_isolation.py` | 8 | JSON file stream → `foreachBatch` Delta `MERGE`, Delta-to-Delta streaming, multi-table GDPR `DELETE`, `sparky.with_conf`, `sparky.isolated` temp-view cleanup, dual isolated Kafka brokers, `sparky.assert_single_stage` |

Zero Docker containers are required: `sparky_kafka` gives every test its own isolated in-memory Kafka broker inside the Spark driver JVM.

## Running the tests

From the repository root (after building Sparky JARs with `sbt packageBin`, running `python3 sparky-python/scripts/sync_jars.py`, and installing `sparky-python` into `.venv`):

```bash
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -v examples/py-delta-streaming

# Switch profile via CLI flag or SPARKY_PROFILE env var:
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=stock examples/py-delta-streaming
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=singleNodeConfig examples/py-delta-streaming
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=planRewrites examples/py-delta-streaming
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=patchedEngine examples/py-delta-streaming
```

## Benchmark results (2026-12-14)

Measured sequentially on the same machine (JDK 21, Python 3.14, PySpark 4.2.0, `delta-spark==4.4.1`, `spark-sql-kafka-0-10_2.13:4.2.0`, warm Ivy cache). Pytest time includes JVM + Py4J gateway boot (~8.5 s) and all **46 tests** (note: even `stock` uses Sparky's in-memory Kafka broker here — running Kafka in Docker would make `stock` slower still):

| Profile | Result | Initial spike | + `LocalRelation` | + Worker Reuse & UDS | Speedup vs. `stock` |
|---|---|---:|---:|---:|---:|
| `stock` | 46 passed | 646.74 s (10 m 47 s) | 646.74 s | 646.74 s | 1.00× |
| `singleNodeConfig` | 46 passed | 162.06 s (2 m 42 s) | 162.06 s | **145.88 s (2 m 26 s)** | **4.43×** |
| `planRewrites` | 46 passed | 164.22 s (2 m 44 s) | 113.22 s (1 m 53 s) | **80.06 s (1 m 20 s)** | **8.08×** |
| **`patchedEngine`** (`DELTA_LAKE`) | **46 passed** | 128.10 s (2 m 08 s) | 82.54 s (1 m 23 s) | **45.00 s** | **14.37×** |

### Profiling notes

Excluding the ~8.5 s JVM + Ivy boot, all 46 streaming + Delta Lake + Kafka + Python UDF tests finish in **~36.5 s (~790 ms/test)**:

- **`singleNodeConfig` (`10 m 47 s → 2 m 26 s`, 4.43×):** Structured Streaming disables AQE, so stock Spark runs 200-partition shuffles + Delta's 50-partition snapshot reconstruction on every micro-batch; enabling Unix Domain Sockets on POSIX also removes Linux's 40 ms TCP Delayed ACK stall on Python workers.
- **`createDataFrame` → JVM `LocalRelation` (`2 m 08 s → 1 m 23 s`):** initializing empty Delta tables (`spark.createDataFrame([], schema)`), seeding dimensions, and test fixtures bypass `PythonRDD` completely.
- **Shared Python worker pool across streaming queries + drain-on-limit (`1 m 23 s → 45.00 s`, 14.37× vs. `stock`):** every Structured Streaming query clones `SparkSession` with a fresh `SPARK_JOB_ARTIFACT_UUID`, causing Spark's `SparkEnv.pythonWorkers` map to miss and spawn + leak a brand new `pyspark.daemon` + worker (~800 ms) on every single streaming query. Normalizing `jobArtifactUUID` to `"default"` when no session artifacts exist (`DrainPythonRule`) + draining `EvalPythonExec` on `isEmpty()`/`limit()` keeps one warm worker pool across all 46 tests, cutting the `patchedEngine` run nearly in half again (**82.54 s → 45.00 s**).
- **`patchedEngine` runs every job inline** (`multi_stage_jobs=0`) with Delta driver-side state and `InMemoryMergeCommand` (0 fallbacks).
