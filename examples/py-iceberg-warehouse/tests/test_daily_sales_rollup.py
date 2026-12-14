"""10 tests covering Gold daily_sales MERGE rollup, window ranking, Pandas UDF, and single-stage checks."""

from __future__ import annotations

import sparky_pyspark as sparky
from warehouse.pipeline import (
    cancel_orders,
    daily_sales_with_margin_score,
    ingest_orders,
    recompute_daily_sales,
    upsert_customers,
)

from .conftest import d, make_customers, make_orders, ts


def _seed_customers(spark, tables):
    upsert_customers(
        spark,
        make_customers(
            spark,
            [
                ("c1", "Alice", "EU", "GOLD", True, ts(8)),
                ("c2", "Bob", "EU", "SILVER", True, ts(8)),
                ("c3", "Cara", "US", "GOLD", True, ts(8)),
            ],
        ),
        tables,
    )


def test_daily_sales_rollup_single_day_single_region(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 2, 5000, "USD", "CONFIRMED"),
                ("o2", "c2", "S2", "EU", d(1), 1, 3000, "USD", "CONFIRMED"),
            ],
        ),
        tables,
    )
    df = recompute_daily_sales(spark, tables)
    row = df.collect()[0]
    assert (row.order_count, row.total_units, row.gross_usd_cents, row.net_usd_cents, row.top_customer_id) == (
        2,
        3,
        13000,
        13000,
        "c1",
    )


def test_daily_sales_multi_region_breakdown(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 1, 4000, "USD", "CONFIRMED"),
                ("o2", "c3", "S2", "US", d(1), 3, 2000, "USD", "CONFIRMED"),
            ],
        ),
        tables,
    )
    rows = {r.region: r.net_usd_cents for r in recompute_daily_sales(spark, tables).collect()}
    assert rows == {"EU": 4000, "US": 6000}


def test_daily_sales_nets_refunded_orders(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 1, 10000, "USD", "CONFIRMED"),
                ("o2", "c2", "S1", "EU", d(1), 1, 2500, "USD", "REFUNDED"),
            ],
        ),
        tables,
    )
    row = recompute_daily_sales(spark, tables).collect()[0]
    assert (row.gross_usd_cents, row.net_usd_cents) == (12500, 7500)


def test_daily_sales_excludes_cancelled_orders(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 1, 10000, "USD", "CONFIRMED"),
                ("o2", "c2", "S2", "EU", d(1), 1, 5000, "USD", "CANCELLED"),
            ],
        ),
        tables,
    )
    row = recompute_daily_sales(spark, tables).collect()[0]
    assert (row.order_count, row.net_usd_cents) == (1, 10000)


def test_daily_sales_merge_deletes_day_when_all_orders_cancelled(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 1, 10000, "USD", "CONFIRMED"),
                ("o2", "c3", "S2", "US", d(2), 1, 8000, "USD", "CONFIRMED"),
            ],
        ),
        tables,
    )
    assert recompute_daily_sales(spark, tables).count() == 2
    cancel_orders(spark, ["o1"], tables)
    after = recompute_daily_sales(spark, tables).collect()
    assert len(after) == 1 and after[0].region == "US"


def test_daily_sales_recomputation_is_idempotent(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(spark, make_orders(spark, [("o1", "c1", "S1", "EU", d(1), 2, 4000, "USD", "CONFIRMED")]), tables)
    first = recompute_daily_sales(spark, tables).collect()
    second = recompute_daily_sales(spark, tables).collect()
    assert first == second


def test_daily_sales_top_customer_tie_breaks_lexicographically(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c2", "S1", "EU", d(1), 1, 5000, "USD", "CONFIRMED"),
                ("o2", "c1", "S2", "EU", d(1), 1, 5000, "USD", "CONFIRMED"),
            ],
        ),
        tables,
    )
    assert recompute_daily_sales(spark, tables).collect()[0].top_customer_id == "c1"


def test_daily_sales_multi_day_partitioned_rollup(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 1, 1000, "USD", "CONFIRMED"),
                ("o2", "c1", "S1", "EU", d(2), 2, 2000, "USD", "CONFIRMED"),
                ("o3", "c1", "S1", "EU", d(3), 3, 3000, "USD", "CONFIRMED"),
            ],
        ),
        tables,
    )
    rows = recompute_daily_sales(spark, tables).orderBy("order_date").collect()
    assert [(r.order_date, r.net_usd_cents) for r in rows] == [
        (d(1), 1000),
        (d(2), 4000),
        (d(3), 9000),
    ]


def test_pandas_udf_margin_score_on_daily_sales(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(
        spark,
        make_orders(
            spark,
            [
                ("o1", "c1", "S1", "EU", d(1), 1, 10000, "USD", "CONFIRMED"),
                ("o2", "c2", "S2", "EU", d(1), 1, 20000, "USD", "CONFIRMED"),
            ],
        ),
        tables,
    )
    recompute_daily_sales(spark, tables)
    scored = daily_sales_with_margin_score(spark, tables).collect()[0]
    assert scored.margin_score == 150.0


def test_single_stage_assertion_on_iceberg_rollup(spark, tables):
    _seed_customers(spark, tables)
    ingest_orders(spark, make_orders(spark, [("o1", "c1", "S1", "EU", d(1), 2, 5000, "USD", "CONFIRMED")]), tables)
    recompute_daily_sales(spark, tables)
    with sparky.assert_single_stage(spark):
        total = spark.table(tables.daily_sales).groupBy("region").sum("net_usd_cents").collect()
    assert total[0][1] == 10000
