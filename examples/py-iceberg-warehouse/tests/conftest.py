"""Pytest fixtures for the batched Apache Iceberg warehouse example."""

from __future__ import annotations

from datetime import date, datetime
from typing import List, Tuple
import pytest
from pyspark.sql import DataFrame, SparkSession, types as T

import sparky_pyspark as sparky
from sparky_pyspark import SparkySession
from warehouse.tables import WarehouseTables, init_tables

CUSTOMER_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.StringType(), False),
        T.StructField("name", T.StringType(), False),
        T.StructField("region", T.StringType(), False),
        T.StructField("tier", T.StringType(), False),
        T.StructField("active", T.BooleanType(), False),
        T.StructField("updated_at", T.TimestampType(), False),
    ]
)

ORDER_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType(), True),
        T.StructField("customer_id", T.StringType(), True),
        T.StructField("sku", T.StringType(), False),
        T.StructField("region", T.StringType(), True),
        T.StructField("order_date", T.DateType(), False),
        T.StructField("quantity", T.IntegerType(), False),
        T.StructField("unit_price_cents", T.LongType(), False),
        T.StructField("currency", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
    ]
)

INVENTORY_ADJ_SCHEMA = T.StructType(
    [
        T.StructField("sku", T.StringType(), False),
        T.StructField("warehouse_region", T.StringType(), False),
        T.StructField("delta_on_hand", T.IntegerType(), False),
        T.StructField("delta_reserved", T.IntegerType(), False),
        T.StructField("unit_cost_cents", T.LongType(), True),
        T.StructField("discontinued", T.BooleanType(), True),
    ]
)


@pytest.fixture(scope="session")
def spark(tmp_path_factory) -> SparkSession:
    warehouse = str(tmp_path_factory.mktemp("iceberg_warehouse"))
    session = (
        SparkySession.builder
        .appName("py-iceberg-warehouse")
        .profile(sparky.env_configured(default="patchedEngine", components=["iceberg"]))
        .with_iceberg(catalog="local", warehouse=warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(autouse=True)
def _isolate_session(spark):
    with sparky.isolated(spark):
        yield


@pytest.fixture
def tables(spark, request) -> WarehouseTables:
    # Unique namespace per test also ensures zero residual filesystem collisions across tests
    ns = f"wh_{abs(hash(request.node.nodeid)) % 10_000_000}"
    t = WarehouseTables(catalog="local", namespace=ns)
    init_tables(spark, t)
    return t


def make_customers(spark: SparkSession, rows: List[Tuple]) -> DataFrame:
    return spark.createDataFrame(rows, schema=CUSTOMER_SCHEMA)


def make_orders(spark: SparkSession, rows: List[Tuple]) -> DataFrame:
    return spark.createDataFrame(rows, schema=ORDER_SCHEMA)


def make_inventory_adj(spark: SparkSession, rows: List[Tuple]) -> DataFrame:
    return spark.createDataFrame(rows, schema=INVENTORY_ADJ_SCHEMA)


def ts(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, 1, hour, minute, 0)


def d(day: int) -> date:
    return date(2026, 12, day)
