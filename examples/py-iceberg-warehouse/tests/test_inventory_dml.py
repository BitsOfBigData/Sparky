"""10 tests covering Iceberg inventory MERGE, UPDATE, DELETE, and stock invariants."""

from __future__ import annotations

from warehouse.pipeline import (
    apply_inventory_adjustments,
    apply_region_cost_discount,
    purge_discontinued_inventory,
)

from .conftest import make_inventory_adj


def test_bulk_load_inventory_skus(spark, tables):
    adj = make_inventory_adj(
        spark,
        [
            ("SKU-1", "EU", 100, 10, 500, False),
            ("SKU-2", "US", 50, 5, 1200, False),
        ],
    )
    apply_inventory_adjustments(spark, adj, tables)
    assert spark.table(tables.inventory).count() == 2


def test_empty_inventory_adjustment_is_noop(spark, tables):
    apply_inventory_adjustments(spark, make_inventory_adj(spark, []), tables)
    assert spark.table(tables.inventory).count() == 0


def test_merge_accumulates_multiple_deltas_in_same_batch(spark, tables):
    adj = make_inventory_adj(
        spark,
        [
            ("SKU-1", "EU", 20, 5, 500, False),
            ("SKU-1", "EU", 30, 10, 550, False),
        ],
    )
    apply_inventory_adjustments(spark, adj, tables)
    row = spark.table(tables.inventory).collect()[0]
    assert (row.on_hand, row.reserved, row.backorder) == (50, 15, False)


def test_merge_clamps_negative_stock_to_zero_and_flags_backorder(spark, tables):
    apply_inventory_adjustments(spark, make_inventory_adj(spark, [("SKU-1", "EU", 10, 2, 500, False)]), tables)
    apply_inventory_adjustments(spark, make_inventory_adj(spark, [("SKU-1", "EU", -25, 5, 500, False)]), tables)
    row = spark.table(tables.inventory).collect()[0]
    assert (row.on_hand, row.reserved, row.backorder) == (0, 7, True)


def test_restock_clears_backorder_flag(spark, tables):
    apply_inventory_adjustments(spark, make_inventory_adj(spark, [("SKU-1", "EU", 2, 10, 500, False)]), tables)
    assert spark.table(tables.inventory).collect()[0].backorder is True
    apply_inventory_adjustments(spark, make_inventory_adj(spark, [("SKU-1", "EU", 20, 0, 500, False)]), tables)
    row = spark.table(tables.inventory).collect()[0]
    assert (row.on_hand, row.backorder) == (22, False)


def test_region_cost_discount_updates_only_active_skus_in_region(spark, tables):
    apply_inventory_adjustments(
        spark,
        make_inventory_adj(
            spark,
            [
                ("SKU-1", "EU", 10, 0, 1000, False),
                ("SKU-2", "EU", 10, 0, 1000, True),
                ("SKU-3", "US", 10, 0, 1000, False),
            ],
        ),
        tables,
    )
    apply_region_cost_discount(spark, "EU", 0.20, tables)
    costs = {r.sku: r.unit_cost_cents for r in spark.table(tables.inventory).collect()}
    assert costs == {"SKU-1": 800, "SKU-2": 1000, "SKU-3": 1000}


def test_purge_discontinued_removes_only_zero_stock_discontinued(spark, tables):
    apply_inventory_adjustments(
        spark,
        make_inventory_adj(
            spark,
            [
                ("SKU-1", "EU", 0, 0, 500, True),
                ("SKU-2", "EU", 5, 0, 500, True),
                ("SKU-3", "EU", 0, 0, 500, False),
            ],
        ),
        tables,
    )
    purge_discontinued_inventory(spark, tables)
    skus = sorted(r.sku for r in spark.table(tables.inventory).collect())
    assert skus == ["SKU-2", "SKU-3"]


def test_same_sku_isolated_by_warehouse_region(spark, tables):
    apply_inventory_adjustments(
        spark,
        make_inventory_adj(
            spark,
            [
                ("SKU-1", "EU", 10, 0, 500, False),
                ("SKU-1", "US", 40, 0, 600, False),
            ],
        ),
        tables,
    )
    apply_inventory_adjustments(spark, make_inventory_adj(spark, [("SKU-1", "EU", -3, 0, 500, False)]), tables)
    by_region = {r.warehouse_region: r.on_hand for r in spark.table(tables.inventory).collect()}
    assert by_region == {"EU": 7, "US": 40}


def test_update_then_delete_chain_on_same_partition(spark, tables):
    apply_inventory_adjustments(
        spark,
        make_inventory_adj(
            spark,
            [
                ("SKU-A", "APAC", 15, 0, 200, False),
                ("SKU-B", "APAC", 10, 0, 300, False),
            ],
        ),
        tables,
    )
    apply_inventory_adjustments(spark, make_inventory_adj(spark, [("SKU-A", "APAC", -15, 0, 200, True)]), tables)
    purge_discontinued_inventory(spark, tables)
    rows = spark.table(tables.inventory).collect()
    assert len(rows) == 1 and rows[0].sku == "SKU-B"


def test_join_inventory_with_orders_for_fulfillment_check(spark, tables):
    apply_inventory_adjustments(
        spark,
        make_inventory_adj(
            spark,
            [
                ("SKU-1", "EU", 10, 0, 500, False),
                ("SKU-2", "EU", 1, 0, 800, False),
            ],
        ),
        tables,
    )
    demand = spark.createDataFrame([("SKU-1", "EU", 4), ("SKU-2", "EU", 5)], ["sku", "warehouse_region", "need"])
    joined = (
        spark.table(tables.inventory)
        .join(demand, ["sku", "warehouse_region"])
        .selectExpr("sku", "on_hand >= need AS can_fulfill")
        .collect()
    )
    assert {r.sku: r.can_fulfill for r in joined} == {"SKU-1": True, "SKU-2": False}
