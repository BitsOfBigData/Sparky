"""6 tests covering Iceberg snapshots, time travel (VERSION AS OF), schema evolution, and metadata."""

from __future__ import annotations

from warehouse.pipeline import (
    apply_inventory_adjustments,
    purge_discontinued_inventory,
    table_snapshots,
    upsert_customers,
)

from .conftest import make_customers, make_inventory_adj, ts


def test_each_write_produces_new_iceberg_snapshot(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "BRONZE", True, ts(9))]), tables)
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "GOLD", True, ts(10))]), tables)
    snaps = table_snapshots(spark, tables.customers)
    assert len(snaps) == 2


def test_time_travel_reads_previous_snapshot_version(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "BRONZE", True, ts(9))]), tables)
    snaps_before = table_snapshots(spark, tables.customers)
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "PLATINUM", True, ts(12))]), tables)

    historical = spark.sql(f"SELECT tier FROM {tables.customers} VERSION AS OF {snaps_before[0]}").collect()
    current = spark.sql(f"SELECT tier FROM {tables.customers}").collect()
    assert historical[0].tier == "BRONZE"
    assert current[0].tier == "PLATINUM"


def test_time_travel_recovers_rows_after_delete(spark, tables):
    apply_inventory_adjustments(
        spark,
        make_inventory_adj(
            spark,
            [
                ("SKU-DEL", "EU", 0, 0, 400, True),
                ("SKU-KEEP", "EU", 10, 0, 400, False),
            ],
        ),
        tables,
    )
    snap_before_delete = table_snapshots(spark, tables.inventory)[-1]
    purge_discontinued_inventory(spark, tables)
    assert spark.table(tables.inventory).count() == 1
    recovered = spark.sql(f"SELECT sku FROM {tables.inventory} VERSION AS OF {snap_before_delete}").collect()
    assert sorted(r.sku for r in recovered) == ["SKU-DEL", "SKU-KEEP"]


def test_snapshot_diff_detects_changed_customers(spark, tables):
    upsert_customers(
        spark,
        make_customers(
            spark,
            [
                ("c1", "Alice", "EU", "SILVER", True, ts(9)),
                ("c2", "Bob", "US", "SILVER", True, ts(9)),
            ],
        ),
        tables,
    )
    s1 = table_snapshots(spark, tables.customers)[-1]
    upsert_customers(spark, make_customers(spark, [("c2", "Bob", "US", "GOLD", True, ts(11))]), tables)
    s2 = table_snapshots(spark, tables.customers)[-1]

    v1 = spark.sql(f"SELECT customer_id, tier FROM {tables.customers} VERSION AS OF {s1}")
    v2 = spark.sql(f"SELECT customer_id, tier FROM {tables.customers} VERSION AS OF {s2}")
    changed = [r.customer_id for r in v2.subtract(v1).collect()]
    assert changed == ["c2"]


def test_iceberg_files_metadata_table_lists_written_data_files(spark, tables):
    upsert_customers(
        spark,
        make_customers(
            spark,
            [
                ("c1", "Alice", "EU", "GOLD", True, ts(9)),
                ("c2", "Bob", "US", "GOLD", True, ts(9)),
            ],
        ),
        tables,
    )
    files = spark.sql(f"SELECT file_path, record_count FROM {tables.customers}.files").collect()
    assert len(files) >= 2
    assert sum(r.record_count for r in files) == 2


def test_schema_evolution_add_column_preserves_old_rows(spark, tables):
    upsert_customers(spark, make_customers(spark, [("c1", "Alice", "EU", "GOLD", True, ts(9))]), tables)
    spark.sql(f"ALTER TABLE {tables.customers} ADD COLUMN loyalty_points BIGINT")
    spark.sql(
        f"""
        INSERT INTO {tables.customers}
        VALUES ('c2', 'Bob', 'US', 'SILVER', true, TIMESTAMP '2026-12-01 10:00:00', 500)
        """
    )
    rows = {r.customer_id: r.loyalty_points for r in spark.table(tables.customers).collect()}
    assert rows == {"c1": None, "c2": 500}
