"""Pytest fixtures and event helpers for the Structured Streaming + foreachBatch + Delta Lake example."""

from __future__ import annotations

import json
from typing import Dict, Optional
import pytest
from pyspark.sql import SparkSession

import sparky_pyspark as sparky
from sparky_pyspark import SparkySession
from ledger.models import CUSTOMER_DIM_SCHEMA, LedgerPaths


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkySession.builder
        .appName("py-delta-streaming")
        .profile(sparky.env_configured(default="patchedEngine", components=["delta"]))
        .with_delta_pip()
        .with_kafka()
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
def paths(tmp_path) -> LedgerPaths:
    return LedgerPaths(root=tmp_path)


def event_json(
    payment_id: Optional[str] = "p1",
    account_id: Optional[str] = "a1",
    amount_cents: Optional[int] = 10_000,
    currency: str = "USD",
    status: str = "CAPTURED",
    event_ts: int = 1000,
    country: str = "US",
) -> str:
    payload: Dict[str, object] = {
        "payment_id": payment_id,
        "account_id": account_id,
        "amount_cents": amount_cents,
        "currency": currency,
        "status": status,
        "event_ts": event_ts,
        "country": country,
    }
    return json.dumps(payload)


def seed_customers(spark: SparkSession, paths: LedgerPaths, rows) -> None:
    df = spark.createDataFrame(rows, schema=CUSTOMER_DIM_SCHEMA)
    df.write.format("delta").mode("overwrite").save(paths.customers)
