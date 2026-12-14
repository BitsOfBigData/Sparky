"""Tests for Python worker reuse (UDS, DrainPythonRule on limit/isEmpty, shared artifact UUID)."""

from __future__ import annotations

import os

import pandas as pd
import pytest
from pyspark.sql import functions as F, types as T

from sparky_pyspark import SparkySession


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkySession.builder.profile("patchedEngine")
        .appName("sparky-worker-reuse-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session


@F.udf(T.IntegerType())
def _scalar_pid(x: int) -> int:
    return os.getpid()


@F.pandas_udf(T.IntegerType())
def _pandas_pid(s: pd.Series) -> pd.Series:
    return pd.Series([os.getpid()] * len(s))


@F.udf(T.IntegerType())
def _boom_udf(x: int) -> int:
    raise ValueError("intentional udf boom")


def test_unix_domain_socket_enabled_on_posix(spark):
    if os.name == "posix":
        assert spark.conf.get("spark.python.unix.domain.socket.enabled") == "true"


def test_limit_and_is_empty_keep_python_worker_alive(spark):
    df = spark.createDataFrame([(i,) for i in range(10)], ["x"])

    # Warm up worker pool
    base_pid = df.select(_scalar_pid("x")).collect()[0][0]
    assert df.select(_pandas_pid("x")).collect()[0][0] == base_pid

    # Repeated isEmpty() / limit(1) / first() on scalar UDF and pandas UDF must not kill the worker
    for _ in range(3):
        assert df.select(_scalar_pid("x").alias("p")).filter("p > 0").isEmpty() is False
        assert df.select(_scalar_pid("x")).collect()[0][0] == base_pid

        assert df.select(_pandas_pid("x").alias("p")).filter("p > 0").isEmpty() is False
        assert df.select(_pandas_pid("x")).collect()[0][0] == base_pid

    assert df.select(_scalar_pid("x")).limit(1).collect()[0][0] == base_pid


def test_new_session_reuses_same_worker_pool(spark):
    df = spark.createDataFrame([(1,), (2,)], ["x"])
    root_pid = df.select(_scalar_pid("x")).collect()[0][0]

    for _ in range(3):
        child = spark.newSession()
        child_df = child.createDataFrame([(1,), (2,)], ["x"])
        assert child_df.select(_scalar_pid("x")).collect()[0][0] == root_pid
        assert child_df.select(_pandas_pid("x")).collect()[0][0] == root_pid


def test_udf_exception_under_limit_still_propagates(spark):
    df = spark.createDataFrame([(1,), (2,)], ["x"])
    with pytest.raises(Exception, match="intentional udf boom"):
        df.select(_boom_udf("x")).limit(1).collect()
