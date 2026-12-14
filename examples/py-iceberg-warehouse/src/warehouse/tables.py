"""Iceberg warehouse schema definitions and table bootstrap helpers."""

from __future__ import annotations

from dataclasses import dataclass
from pyspark.sql import SparkSession


@dataclass(frozen=True)
class WarehouseTables:
    catalog: str = "local"
    namespace: str = "warehouse"

    @property
    def fq_namespace(self) -> str:
        return f"{self.catalog}.{self.namespace}"

    @property
    def customers(self) -> str:
        return f"{self.fq_namespace}.customers"

    @property
    def orders(self) -> str:
        return f"{self.fq_namespace}.orders"

    @property
    def dead_letter(self) -> str:
        return f"{self.fq_namespace}.dead_letter"

    @property
    def inventory(self) -> str:
        return f"{self.fq_namespace}.inventory"

    @property
    def daily_sales(self) -> str:
        return f"{self.fq_namespace}.daily_sales"

    @property
    def audit_log(self) -> str:
        return f"{self.fq_namespace}.audit_log"


def init_tables(spark: SparkSession, tables: WarehouseTables) -> None:
    """Create the Iceberg namespace and all warehouse tables if they do not exist."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {tables.fq_namespace}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {tables.customers} (
            customer_id STRING,
            name STRING,
            region STRING,
            tier STRING,
            active BOOLEAN,
            updated_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (region)
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {tables.orders} (
            order_id STRING,
            customer_id STRING,
            sku STRING,
            region STRING,
            order_date DATE,
            quantity INT,
            unit_price_cents BIGINT,
            currency STRING,
            usd_amount_cents BIGINT,
            status STRING,
            risk_tag STRING
        ) USING iceberg
        PARTITIONED BY (region, days(order_date))
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {tables.dead_letter} (
            order_id STRING,
            customer_id STRING,
            reason STRING,
            raw_amount BIGINT
        ) USING iceberg
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {tables.inventory} (
            sku STRING,
            warehouse_region STRING,
            on_hand INT,
            reserved INT,
            unit_cost_cents BIGINT,
            discontinued BOOLEAN,
            backorder BOOLEAN
        ) USING iceberg
        PARTITIONED BY (warehouse_region)
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {tables.daily_sales} (
            order_date DATE,
            region STRING,
            order_count BIGINT,
            total_units BIGINT,
            gross_usd_cents BIGINT,
            net_usd_cents BIGINT,
            top_customer_id STRING
        ) USING iceberg
        PARTITIONED BY (region)
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {tables.audit_log} (
            event_type STRING,
            entity_id STRING,
            detail STRING
        ) USING iceberg
        """
    )
