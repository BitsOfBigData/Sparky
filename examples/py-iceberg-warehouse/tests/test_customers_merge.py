"""10 tests covering batched Iceberg customer MERGE, deduplication, and updates."""

from __future__ import annotations

from pyspark.sql import functions as F
from warehouse.pipeline import deactivate_customers_in_region, upsert_customers

from .conftest import make_customers, ts


def test_insert_initial_customers(spark, tables):
    df = make_customers(
        spark,
        [
            ("c1", "Alice", "EU", "GOLD", True, ts(9)),
            ("c2", "Bob", "US", "SILVER", True, ts(9)),
        ],
    )
    upsert_customers(spark, df, tables)
    rows = spark.table(tables.customers).orderBy("customer_id").collect()
    assert [(r.customer_id, r.name, r.tier) for r in rows] == [("c1", "Alice", "GOLD"), ("c2", "Bob", "SILVER")]


def test_empty_customer_batch_is_noop(spark, tables):
    empty = make_customers(spark, [])
    upsert_customers(spark, empty, tables)
    assert spark.table(tables.customers).count() == 0


def test_dedup_within_single_batch_keeps_latest_timestamp(spark, tables):
    df = make_customers(
        spark,
        [
            ("c1", "Alice Old", "EU", "BRONZE", True, ts(8)),
            ("c1", "Alice New", "EU", "PLATINUM", True, ts(11)),
            ("c1", "Alice Mid", "EU", "GOLD", True, ts(9)),
        ],
    )
    upsert_customers(spark, df, tables)
    row = spark.table(tables.customers).collect()[0]
    assert (row.name, row.tier, row.updated_at) == ("Alice New", "PLATINUM", ts(11))


def test_merge_updates_existing_and_inserts_new(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "SILVER", True, ts(9))]), tables)
    upsert_customers(
        spark,
        make_customers(
            spark,
            [
                ("c1", "Alice Upgraded", "EU", "GOLD", True, ts(10)),
                ("c2", "Bob", "US", "BRONZE", True, ts(10)),
            ],
        ),
        tables,
    )
    rows = spark.table(tables.customers).orderBy("customer_id").collect()
    assert [(r.customer_id, r.name, r.tier) for r in rows] == [
        ("c1", "Alice Upgraded", "GOLD"),
        ("c2", "Bob", "BRONZE"),
    ]


def test_merge_ignores_stale_customer_update(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice Latest", "EU", "GOLD", True, ts(12))]), tables)
    upsert_customers(spark, make_customers(spark, [("c1", "Alice Stale", "EU", "BRONZE", False, ts(10))]), tables)
    row = spark.table(tables.customers).collect()[0]
    assert (row.name, row.tier, row.active) == ("Alice Latest", "GOLD", True)


def test_merge_same_timestamp_overwrites_idempotently(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice v1", "EU", "SILVER", True, ts(10))]), tables)
    upsert_customers(spark, make_customers(spark, [("c1", "Alice v2", "EU", "SILVER", True, ts(10))]), tables)
    assert spark.table(tables.customers).count() == 1
    assert spark.table(tables.customers).collect()[0].name == "Alice v2"


def test_merge_moves_customer_across_partitions(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "GOLD", True, ts(9))]), tables)
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "APAC", "GOLD", True, ts(12))]), tables)
    rows = spark.table(tables.customers).collect()
    assert len(rows) == 1
    assert rows[0].region == "APAC"


def test_soft_deactivate_customer_via_merge(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "GOLD", True, ts(9))]), tables)
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "GOLD", False, ts(14))]), tables)
    assert spark.table(tables.customers).filter("active = false").count() == 1


def test_deactivate_customers_in_region_update(spark, tables):
    upsert_customers(
        spark,
        make_customers(
            spark,
            [
                ("c1", "Alice", "EU", "GOLD", True, ts(9)),
                ("c2", "Bob", "US", "GOLD", True, ts(9)),
                ("c3", "Cara", "EU", "SILVER", True, ts(9)),
            ],
        ),
        tables,
    )
    deactivate_customers_in_region(spark, "EU", tables)
    active_ids = [r.customer_id for r in spark.table(tables.customers).filter("active = true").collect()]
    assert active_ids == ["c2"]


def test_bulk_customer_upsert_across_multiple_regions(spark, tables):
    regions = ["EU", "US", "APAC", "LATAM"]
    batch1 = [(f"c{i:03d}", f"User {i}", regions[i % 4], "SILVER", True, ts(9)) for i in range(40)]
    upsert_customers(spark, make_customers(spark, batch1), tables)
    batch2 = [(f"c{i:03d}", f"User {i} VIP", regions[i % 4], "GOLD", True, ts(11)) for i in range(0, 40, 2)]
    upsert_customers(spark, make_customers(spark, batch2), tables)
    counts = {
        r.tier: r["count"]
        for r in spark.table(tables.customers).groupBy("tier").agg(F.count("*").alias("count")).collect()
    }
    assert counts == {"GOLD": 20, "SILVER": 20}
