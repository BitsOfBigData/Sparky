"""Batched Apache Iceberg lakehouse transformations (Bronze -> Silver -> Gold)."""

from __future__ import annotations

from typing import Dict, List, Optional
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from .tables import WarehouseTables

FX_RATES_TO_USD: Dict[str, float] = {
    "USD": 1.0,
    "EUR": 1.10,
    "GBP": 1.25,
    "PLN": 0.25,
}


@F.udf(T.StringType())
def classify_order_risk(usd_cents: Optional[int], qty: Optional[int]) -> str:
    if usd_cents is None or qty is None:
        return "UNKNOWN"
    if usd_cents >= 100_000 or qty >= 50:
        return "HIGH"
    if usd_cents >= 25_000:
        return "MEDIUM"
    return "LOW"


@F.pandas_udf(T.DoubleType())
def compute_margin_score(net_cents: pd.Series, order_count: pd.Series) -> pd.Series:
    avg = net_cents.astype("float64") / order_count.clip(lower=1).astype("float64")
    return (avg / 100.0).round(2)


def upsert_customers(spark: SparkSession, incoming_df: DataFrame, tables: WarehouseTables) -> None:
    """Deduplicate incoming customer batch (newest `updated_at` wins) and MERGE into Iceberg."""
    if incoming_df.isEmpty():
        return

    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    deduped = (
        incoming_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    view = "_sparky_wh_customers_src"
    deduped.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"""
            MERGE INTO {tables.customers} t
            USING {view} s
            ON t.customer_id = s.customer_id
            WHEN MATCHED AND s.updated_at >= t.updated_at THEN
                UPDATE SET
                    t.name = s.name,
                    t.region = s.region,
                    t.tier = s.tier,
                    t.active = s.active,
                    t.updated_at = s.updated_at
            WHEN NOT MATCHED THEN
                INSERT (customer_id, name, region, tier, active, updated_at)
                VALUES (s.customer_id, s.name, s.region, s.tier, s.active, s.updated_at)
            """
        )
    finally:
        spark.catalog.dropTempView(view)


def deactivate_customers_in_region(spark: SparkSession, region: str, tables: WarehouseTables) -> None:
    spark.sql(
        f"""
        UPDATE {tables.customers}
        SET active = false
        WHERE region = '{region}'
        """
    )


def ingest_orders(spark: SparkSession, raw_orders_df: DataFrame, tables: WarehouseTables) -> None:
    """Validate, convert currency, enrich with Python UDF, quarantine bad rows, MERGE valid orders."""
    if raw_orders_df.isEmpty():
        return

    w = Window.partitionBy("order_id").orderBy(F.col("order_date").desc(), F.col("unit_price_cents").desc())
    deduped = (
        raw_orders_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    customers_df = spark.table(tables.customers).select(
        F.col("customer_id").alias("_c_id"),
        F.col("region").alias("_c_region"),
        F.col("active").alias("_c_active"),
    )

    joined = deduped.join(customers_df, deduped["customer_id"] == customers_df["_c_id"], "left")

    fx_expr = F.lit(None).cast("double")
    for cur, rate in FX_RATES_TO_USD.items():
        fx_expr = F.when(F.col("currency") == cur, F.lit(rate)).otherwise(fx_expr)

    classified = (
        joined.withColumn(
            "_reason",
            F.when(F.col("order_id").isNull(), F.lit("MISSING_ORDER_ID"))
            .when(F.col("quantity") <= 0, F.lit("INVALID_QUANTITY"))
            .when(F.col("unit_price_cents") < 0, F.lit("NEGATIVE_PRICE"))
            .when(fx_expr.isNull(), F.lit("UNSUPPORTED_CURRENCY"))
            .when(F.col("_c_id").isNull(), F.lit("UNKNOWN_CUSTOMER"))
            .when(F.col("_c_active") == F.lit(False), F.lit("INACTIVE_CUSTOMER"))
            .otherwise(F.lit(None)),
        )
        .withColumn(
            "usd_amount_cents",
            F.round(F.col("quantity") * F.col("unit_price_cents") * fx_expr).cast("bigint"),
        )
    )

    bad_rows = classified.filter(F.col("_reason").isNotNull()).select(
        F.col("order_id"),
        F.col("customer_id"),
        F.col("_reason").alias("reason"),
        (F.col("quantity") * F.col("unit_price_cents")).cast("bigint").alias("raw_amount"),
    )
    if not bad_rows.isEmpty():
        bad_rows.writeTo(tables.dead_letter).append()

    valid_rows = (
        classified.filter(F.col("_reason").isNull())
        .withColumn("region", F.coalesce(F.col("region"), F.col("_c_region")))
        .withColumn("risk_tag", classify_order_risk(F.col("usd_amount_cents"), F.col("quantity")))
        .select(
            "order_id",
            "customer_id",
            "sku",
            "region",
            "order_date",
            "quantity",
            "unit_price_cents",
            "currency",
            "usd_amount_cents",
            "status",
            "risk_tag",
        )
    )

    if not valid_rows.isEmpty():
        view = "_sparky_wh_orders_src"
        valid_rows.createOrReplaceTempView(view)
        try:
            spark.sql(
                f"""
                MERGE INTO {tables.orders} t
                USING {view} s
                ON t.order_id = s.order_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """
            )
            audit = valid_rows.select(
                F.lit("ORDER_UPSERT").alias("event_type"),
                F.col("order_id").alias("entity_id"),
                F.concat_ws(":", F.col("status"), F.col("risk_tag")).alias("detail"),
            )
            audit.writeTo(tables.audit_log).append()
        finally:
            spark.catalog.dropTempView(view)


def cancel_orders(spark: SparkSession, order_ids: List[str], tables: WarehouseTables) -> None:
    if not order_ids:
        return
    ids_sql = ", ".join(f"'{oid}'" for oid in order_ids)
    spark.sql(
        f"""
        UPDATE {tables.orders}
        SET status = 'CANCELLED'
        WHERE order_id IN ({ids_sql})
        """
    )


def delete_cancelled_orders(spark: SparkSession, tables: WarehouseTables) -> None:
    spark.sql(f"DELETE FROM {tables.orders} WHERE status = 'CANCELLED'")


def apply_inventory_adjustments(spark: SparkSession, adj_df: DataFrame, tables: WarehouseTables) -> None:
    """MERGE stock deltas into Iceberg inventory, clamping `on_hand` >= 0 and flagging backorders."""
    if adj_df.isEmpty():
        return
    agg = adj_df.groupBy("sku", "warehouse_region").agg(
        F.sum("delta_on_hand").cast("int").alias("delta_on_hand"),
        F.sum("delta_reserved").cast("int").alias("delta_reserved"),
        F.last("unit_cost_cents").cast("bigint").alias("unit_cost_cents"),
        F.max("discontinued").alias("discontinued"),
    )
    view = "_sparky_wh_inv_src"
    agg.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"""
            MERGE INTO {tables.inventory} t
            USING {view} s
            ON t.sku = s.sku AND t.warehouse_region = s.warehouse_region
            WHEN MATCHED THEN
                UPDATE SET
                    t.on_hand = GREATEST(0, t.on_hand + s.delta_on_hand),
                    t.reserved = GREATEST(0, t.reserved + s.delta_reserved),
                    t.unit_cost_cents = COALESCE(s.unit_cost_cents, t.unit_cost_cents),
                    t.discontinued = COALESCE(s.discontinued, t.discontinued),
                    t.backorder = (GREATEST(0, t.on_hand + s.delta_on_hand) < GREATEST(0, t.reserved + s.delta_reserved))
            WHEN NOT MATCHED THEN
                INSERT (sku, warehouse_region, on_hand, reserved, unit_cost_cents, discontinued, backorder)
                VALUES (
                    s.sku,
                    s.warehouse_region,
                    GREATEST(0, s.delta_on_hand),
                    GREATEST(0, s.delta_reserved),
                    COALESCE(s.unit_cost_cents, 0),
                    COALESCE(s.discontinued, false),
                    (GREATEST(0, s.delta_on_hand) < GREATEST(0, s.delta_reserved))
                )
            """
        )
    finally:
        spark.catalog.dropTempView(view)


def apply_region_cost_discount(spark: SparkSession, region: str, pct: float, tables: WarehouseTables) -> None:
    factor = 1.0 - pct
    spark.sql(
        f"""
        UPDATE {tables.inventory}
        SET unit_cost_cents = CAST(ROUND(unit_cost_cents * {factor}) AS BIGINT)
        WHERE warehouse_region = '{region}' AND NOT discontinued
        """
    )


def purge_discontinued_inventory(spark: SparkSession, tables: WarehouseTables) -> None:
    spark.sql(f"DELETE FROM {tables.inventory} WHERE discontinued = true AND on_hand = 0")


def recompute_daily_sales(spark: SparkSession, tables: WarehouseTables) -> DataFrame:
    """Recompute Gold `daily_sales` from Silver `orders` using MERGE + WHEN NOT MATCHED BY SOURCE DELETE."""
    orders = spark.table(tables.orders).filter(F.col("status").isin("CONFIRMED", "REFUNDED"))

    cust_day = orders.groupBy("order_date", "region", "customer_id").agg(
        F.sum(F.when(F.col("status") == "CONFIRMED", F.col("usd_amount_cents")).otherwise(0)).alias("cust_net")
    )
    top_w = Window.partitionBy("order_date", "region").orderBy(F.col("cust_net").desc(), F.col("customer_id").asc())
    top_cust = (
        cust_day.withColumn("_rk", F.row_number().over(top_w))
        .filter(F.col("_rk") == 1)
        .select("order_date", "region", F.col("customer_id").alias("top_customer_id"))
    )

    rollup = (
        orders.groupBy("order_date", "region")
        .agg(
            F.count("*").alias("order_count"),
            F.sum("quantity").cast("bigint").alias("total_units"),
            F.sum("usd_amount_cents").cast("bigint").alias("gross_usd_cents"),
            F.sum(
                F.when(F.col("status") == "REFUNDED", -F.col("usd_amount_cents")).otherwise(F.col("usd_amount_cents"))
            )
            .cast("bigint")
            .alias("net_usd_cents"),
        )
        .join(top_cust, ["order_date", "region"], "left")
    )

    view = "_sparky_wh_daily_sales_src"
    rollup.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"""
            MERGE INTO {tables.daily_sales} t
            USING {view} s
            ON t.order_date = s.order_date AND t.region = s.region
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE THEN DELETE
            """
        )
    finally:
        spark.catalog.dropTempView(view)

    return spark.table(tables.daily_sales)


def daily_sales_with_margin_score(spark: SparkSession, tables: WarehouseTables) -> DataFrame:
    df = spark.table(tables.daily_sales)
    return df.withColumn("margin_score", compute_margin_score(F.col("net_usd_cents"), F.col("order_count")))


def table_snapshots(spark: SparkSession, table_name: str) -> List[int]:
    rows = spark.sql(f"SELECT snapshot_id FROM {table_name}.snapshots ORDER BY committed_at ASC").collect()
    return [int(r["snapshot_id"]) for r in rows]
