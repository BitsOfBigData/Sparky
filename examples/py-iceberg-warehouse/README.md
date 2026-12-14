# py-iceberg-warehouse

Batched **Apache Iceberg** lakehouse example in Python (PySpark + `pytest`), tested across plain Spark (`stock`) and all three Sparky profiles (`singleNodeConfig`, `planRewrites`, `patchedEngine`).

## Workload

A Bronze → Silver → Gold e-commerce batch warehouse built on 6 Iceberg tables under a Hadoop catalog (`local.<namespace>`):

```
customers (batch DF) ──► dedup (Window) ──► MERGE INTO local.<ns>.customers (partitioned by region)
                                                 │
orders (batch DF) ─────► validate + FX + join ───┼──► bad rows ──► local.<ns>.dead_letter
                         + Python @udf risk tag  ├──► MERGE INTO local.<ns>.orders (region, days(order_date))
                                                 └──► append ────► local.<ns>.audit_log

inventory deltas ──────► groupBy + clamp ───────────► MERGE INTO / UPDATE / DELETE local.<ns>.inventory

orders (Silver) ───────► Window top-customer + agg ─► MERGE INTO local.<ns>.daily_sales
                         + Pandas @pandas_udf score   (... WHEN NOT MATCHED BY SOURCE THEN DELETE)
```

What the **46 `pytest` tests** across 5 modules exercise:

| Module | Tests | What it covers |
|---|---:|---|
| `tests/test_customers_merge.py` | 10 | Deduplication (`Window`), latest-timestamp-wins `MERGE INTO`, stale event rejection, cross-partition moves, regional `UPDATE`, bulk multi-region upsert |
| `tests/test_orders_pipeline.py` | 10 | Multi-currency conversion, Python `@F.udf` risk tagging, dead-letter quarantine (invalid qty/price/currency, unknown/inactive customer), null-region fallback, order `UPDATE` + `DELETE` |
| `tests/test_inventory_dml.py` | 10 | Stock delta `MERGE INTO`, non-negative clamping & backorder flags, conditional regional `UPDATE` discount, discontinued `DELETE`, multi-warehouse isolation, fulfillment joins |
| `tests/test_daily_sales_rollup.py` | 10 | Daily/regional Gold `MERGE INTO` with `WHEN NOT MATCHED BY SOURCE THEN DELETE`, refund netting, window tie-breaking, `@F.pandas_udf` margin scoring, `sparky.assert_single_stage` |
| `tests/test_time_travel_and_maintenance.py` | 6 | Snapshot history (`.snapshots`), time travel (`VERSION AS OF`), post-delete recovery, snapshot diffs, `.files` metadata table, schema evolution (`ALTER TABLE ADD COLUMN`) |

Each test runs in a shared session-scoped `SparkSession` with `sparky.isolated(spark)` automatically cleaning up temp views, runtime confs, and v2 Iceberg namespaces/tables between tests.

## Running the tests

From the repository root (after building Sparky JARs with `sbt packageBin`, running `python3 sparky-python/scripts/sync_jars.py`, and installing `sparky-python` into `.venv`):

```bash
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -v examples/py-iceberg-warehouse

# Switch profile via CLI flag or SPARKY_PROFILE env var:
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=stock examples/py-iceberg-warehouse
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=singleNodeConfig examples/py-iceberg-warehouse
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=planRewrites examples/py-iceberg-warehouse
JAVA_HOME=~/.local/opt/jdk21 sparky-python/.venv/bin/pytest -q --sparky-profile=patchedEngine examples/py-iceberg-warehouse
```

## Benchmark results (2026-12-14)

Measured sequentially on the same machine (JDK 21, Python 3.14, PySpark 4.2.0, `iceberg-spark-runtime-4.2_2.13:1.13.0-SNAPSHOT`, warm Ivy cache). Pytest time includes JVM + Py4J gateway boot (~6.5 s) and all **46 tests** (creating and dropping 6 Iceberg tables per test = 276 tables):

| Profile | Result | Initial spike | Final (with PySpark opts) | Speedup vs. `stock` |
|---|---|---:|---:|---:|
| `stock` | 46 passed | 64.33 s | 64.33 s | 1.00× |
| `singleNodeConfig` | 46 passed | 60.53 s | **52.42 s** | **1.23×** |
| `planRewrites` | 46 passed | 57.80 s | **36.22 s** | **1.78×** |
| **`patchedEngine`** (`ICEBERG`) | **46 passed** | 44.56 s | **27.81 s** | **2.31×** |

### Profiling notes

Every `MERGE INTO` and `APPEND` in this suite executes through Sparky's `InMemoryIcebergDml` with **0 fallbacks**. Excluding the ~6.5 s JVM + Ivy boot, the 46 Iceberg tests complete in **~21.3 s (~460 ms/test)**:

- **`createDataFrame` → JVM `LocalRelation` (`planRewrites` & `patchedEngine`):** bypasses PySpark's `PythonRDD` daemon round-trip for small local test inputs via `PyLocalRelationBridge` (~6.4 ms vs ~60 ms per `createDataFrame + collect`, **9.3× faster**), cutting `patchedEngine` from **44.56 s → 30.62 s**.
- **Unix Domain Sockets (`spark.python.unix.domain.socket.enabled=true` on POSIX):** eliminates Linux's 40 ms loopback TCP Delayed ACK stall on reused Python UDF workers (**67.5 ms → 25.0 ms** per `@F.udf` call).
- **Named Iceberg catalog tuning + direct JVM v2 catalog isolation:** `IcebergSupport.adjustOptions` mirrors Sparky's catalog settings onto named catalogs (`local.*`), and `Isolation` snapshots/drops v2 namespaces & tables via Spark's JVM `CatalogManager` directly (**124 ms → 14 ms** per test), bringing `patchedEngine` down to **27.81 s (2.31× vs. `stock`)**.
- **Remaining floor (~460 ms/test warm):** 6 Iceberg `CREATE TABLE` DDL commits (~154 ms/test) + Python `@F.udf` / `@F.pandas_udf` worker IPC + Iceberg Parquet writes.
