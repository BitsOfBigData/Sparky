# py-iceberg-warehouse

`py-iceberg-warehouse` is a Python (PySpark + `pytest`) Bronze → Silver → Gold batch warehouse built on six Apache Iceberg tables under a named Hadoop catalog (`local.<namespace>`): `customers`, `orders`, `dead_letter`, `inventory`, `daily_sales`, and `audit_log`.

Each of its 46 tests runs inside a fresh Iceberg namespace (creating and dropping 6 Iceberg tables per test — 276 tables per suite run) and exercises Iceberg `MERGE INTO` (including `WHEN NOT MATCHED BY SOURCE THEN DELETE`), `UPDATE`, `DELETE`, hidden partitioning (`region, days(order_date)`), `VERSION AS OF` time travel, `.snapshots` / `.files` metadata tables, `ALTER TABLE ADD COLUMN` schema evolution, Python `@F.udf`, and Pandas `@F.pandas_udf`. No Kafka or Docker is required.

## Pipeline

```text
py-iceberg-warehouse  ·  PySpark Batch  ·  6 Apache Iceberg Tables (local.<ns>)

  1. Customers (Bronze -> Silver)
     customers DF -> Window(customer_id, updated_at desc)      [shuffle]
                  -> [MERGE INTO] local.<ns>.customers         [shuffle]
                     (partitioned by region; newest updated_at wins)
                  -> deactivate_customers_in_region: [UPDATE] customers

  2. Orders (Bronze -> Silver)
     orders DF -> Window(order_id)                             [shuffle]
               -> left join local.<ns>.customers               [shuffle]
               -> FX to usd_amount_cents + validate
                    ├── invalid -> [side output] [APPEND] local.<ns>.dead_letter
                    └── valid   -> @F.udf classify_order_risk
                                     ├─> [MERGE INTO] local.<ns>.orders [shuffle]
                                     │   (partitioned by region, days(order_date))
                                     └─> [APPEND] local.<ns>.audit_log
               -> cancel_orders / delete_cancelled: [UPDATE] / [DELETE] orders

  3. Inventory (Silver DML)
     adjustments DF -> groupBy(sku, warehouse_region).agg(...) [shuffle]
                    -> [MERGE INTO] local.<ns>.inventory       [shuffle]
                       (clamp on_hand >= 0, backorder flag; by region)
                    -> apply_region_cost_discount: [UPDATE] inventory
                    -> purge_discontinued_inventory: [DELETE] inventory

  4. Daily Sales (Silver -> Gold)
     local.<ns>.orders (CONFIRMED / REFUNDED)
        ├──> groupBy(date, region, customer_id) [shuffle]
        │    -> Window top1 [shuffle] ──────────────────────────────┐
        └──> groupBy(date, region).agg(count, sum, net) [shuffle] ──┤
                                                                    v
                                                     left join [shuffle]
                                                                    │
                                                                    v
                                       [MERGE INTO] local.<ns>.daily_sales [shuffle]
                                       (... WHEN NOT MATCHED BY SOURCE THEN DELETE)
                                                                    │
                                                                    v
                                       @F.pandas_udf compute_margin_score (read path)

legend: [shuffle] stage boundary · [MERGE INTO]/[UPDATE]/[DELETE]/[APPEND] Iceberg writes
        [side output] dead_letter routing
```

## What the tests cover

46 sequential `pytest` tests across 5 modules under `examples/py-iceberg-warehouse/tests/`. Every test gets a unique namespace (`wh_<hash>`) and is cleaned up automatically by `sparky.isolated(spark)` via Spark's JVM `CatalogManager`.

| Module | Tests | What it covers |
|---|---:|---|
| `test_customers_merge.py` | 10 | Initial insert, empty batch no-op, Window deduplication, `MERGE INTO` update + insert, stale update rejection, idempotent overwrite, cross-partition move (`EU → APAC`), soft deactivation, regional `UPDATE`, 40-customer multi-region upsert |
| `test_orders_pipeline.py` | 10 | Valid ingestion + `audit_log`, empty batch no-op, EUR/GBP/PLN FX conversion, `@F.udf classify_order_risk`, dead-letter quarantine (bad qty/price/currency, unknown/inactive customer), null-region fallback, in-batch dedup, MERGE overwrite, `UPDATE` cancel + `DELETE` |
| `test_inventory_dml.py` | 10 | Bulk SKU load, empty no-op, multi-delta aggregation, non-negative clamping + `backorder` flag, restock clearing backorder, regional cost discount `UPDATE`, discontinued `DELETE`, multi-region isolation, update-then-delete chain, fulfillment join |
| `test_daily_sales_rollup.py` | 10 | Single-day and multi-region rollups, refund netting, `CANCELLED` exclusion, `WHEN NOT MATCHED BY SOURCE THEN DELETE`, idempotent recompute, `top_customer_id` lexicographical tie-break, multi-day partitioned rollup, `@F.pandas_udf compute_margin_score`, `sparky.assert_single_stage` |
| `test_time_travel_and_maintenance.py` | 6 | `.snapshots` history, `VERSION AS OF` previous snapshot, post-delete recovery, snapshot diff (`subtract`), `.files` metadata table, `ALTER TABLE ADD COLUMN` schema evolution |

## Adopting Sparky

### 1. The session (required)

Swap `SparkSession.builder` for `SparkySession.builder` in `conftest.py` using `sparky.env_configured(...)` so `--sparky-profile` or `SPARKY_PROFILE` switches profiles from the command line, and wrap each test in `sparky.isolated(spark)` to reset views, confs, and Iceberg namespaces. This suite uses no Kafka.

*File: `examples/py-iceberg-warehouse/tests/conftest.py`*

Before:

```python
from pyspark.sql import SparkSession

session = (
    SparkSession.builder
    .appName("py-iceberg-warehouse")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", warehouse)
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
```

After:

```python
import sparky_pyspark as sparky
from sparky_pyspark import SparkySession

session = (
    SparkySession.builder
    .appName("py-iceberg-warehouse")
    .profile(sparky.env_configured(default="patchedEngine"), components=["iceberg"])
    .with_iceberg(catalog="local", warehouse=warehouse)
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
```

Switch profiles on the command line via `--sparky-profile=<stock|singleNodeConfig|planRewrites|patchedEngine>`.

## Benchmark

2026-12-14, 16-core Linux, JDK 21, Python 3.14, PySpark 4.2.0, `iceberg-spark-runtime-4.2_2.13:1.13.0-SNAPSHOT` (Apache Snapshots), warm Ivy cache. Single sequential `pytest` run per profile (no `pytest-xdist`). Total time includes ~6.5 s of JVM + Py4J boot and creating/dropping 276 Iceberg tables across all 46 tests.

| Profile | Result | Pytest time | vs `stock` | vs `singleNodeConfig` |
|---|---|---:|---:|---:|
| `stock` (plain Spark + Iceberg) | 46 passed | 64.33 s | 1.00× | |
| `singleNodeConfig` | 46 passed | 52.42 s | 1.23× | 1.00× |
| `planRewrites` | 46 passed | 36.22 s | 1.78× | 1.45× |
| `patchedEngine` (`ICEBERG`) | 46 passed | 27.81 s | 2.31× | 1.88× |

Every `MERGE INTO`, `UPDATE`, `DELETE`, and `APPEND` runs through `InMemoryIcebergDml` with zero fallbacks; `PyLocalRelationBridge` removes `PythonRDD` overhead from `createDataFrame` test fixtures, and `IcebergSupport` mirrors catalog tuning onto the named `local` catalog.

## Reproduce

No Docker required. From the repository root:

```bash
sbt packageBin
python3 sparky-python/scripts/sync_jars.py
pip install -e ./sparky-python

pytest -v examples/py-iceberg-warehouse/tests

# Compare profiles without changing code:
pytest -q --sparky-profile=stock examples/py-iceberg-warehouse/tests
pytest -q --sparky-profile=singleNodeConfig examples/py-iceberg-warehouse/tests
pytest -q --sparky-profile=planRewrites examples/py-iceberg-warehouse/tests
pytest -q --sparky-profile=patchedEngine examples/py-iceberg-warehouse/tests
```

## Source

Browse the complete project on GitHub: [examples/py-iceberg-warehouse](https://github.com/BitsOfBigData/Sparky/tree/main/examples/py-iceberg-warehouse).
