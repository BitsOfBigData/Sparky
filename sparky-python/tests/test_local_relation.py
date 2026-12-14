"""Tests for Sparky's `createDataFrame` -> JVM `LocalRelation` fast-path."""

from __future__ import annotations

import datetime
import math
from decimal import Decimal

import pytest
from pyspark.errors import PySparkTypeError
from pyspark.sql import Row, types as T

import sparky_pyspark as sparky
from sparky_pyspark import SparkySession
from sparky_pyspark._local_relation import (
    LOCAL_RELATION_ENABLED_CONF,
    LOCAL_RELATION_MAX_BYTES_CONF,
    LOCAL_RELATION_MAX_ROWS_CONF,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkySession.builder.profile("patchedEngine")
        .appName("sparky-local-relation-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session


def _plan_str(df) -> str:
    return df._jdf.queryExecution().executedPlan().toString()


def test_uses_local_table_scan_when_enabled(spark):
    stats = sparky.local_relation_stats(spark)
    stats.reset()

    df = spark.createDataFrame([(1, "alice"), (2, "bob")], ["id", "name"])
    assert "LocalTableScan" in _plan_str(df)
    assert "ExistingRDD" not in _plan_str(df)
    assert stats.hits == 1
    assert stats.fallbacks == 0
    assert df.collect() == [Row(id=1, name="alice"), Row(id=2, name="bob")]


def test_disabled_via_with_conf_uses_stock_rdd(spark):
    stats = sparky.local_relation_stats(spark)
    stats.reset()

    with sparky.with_conf(spark, {LOCAL_RELATION_ENABLED_CONF: "false"}):
        df = spark.createDataFrame([(1, "alice")], ["id", "name"])
        assert "ExistingRDD" in _plan_str(df)
        assert stats.hits == 0
        assert df.collect() == [Row(id=1, name="alice")]


def test_all_spark_types_match_stock_exact(spark):
    schema = T.StructType(
        [
            T.StructField("c_bool", T.BooleanType(), True),
            T.StructField("c_byte", T.ByteType(), True),
            T.StructField("c_short", T.ShortType(), True),
            T.StructField("c_int", T.IntegerType(), True),
            T.StructField("c_long", T.LongType(), True),
            T.StructField("c_float", T.FloatType(), True),
            T.StructField("c_double", T.DoubleType(), True),
            T.StructField("c_dec", T.DecimalType(18, 4), True),
            T.StructField("c_str", T.StringType(), True),
            T.StructField("c_bin", T.BinaryType(), True),
            T.StructField("c_date", T.DateType(), True),
            T.StructField("c_ts", T.TimestampType(), True),
            T.StructField("c_interval", T.DayTimeIntervalType(), True),
            T.StructField("c_arr", T.ArrayType(T.IntegerType()), True),
            T.StructField("c_map", T.MapType(T.StringType(), T.LongType()), True),
            T.StructField(
                "c_struct",
                T.StructType(
                    [
                        T.StructField("k", T.StringType(), True),
                        T.StructField("v", T.IntegerType(), True),
                    ]
                ),
                True,
            ),
        ]
    )

    rows = [
        (
            True,
            12,
            32000,
            123456,
            9_000_000_000,
            1.5,
            3.1415926535,
            Decimal("123456.7890"),
            "hello ąęółśżźćń 🚀",
            b"\x00\x01\xffabc",
            datetime.date(2026, 12, 13),
            datetime.datetime(2026, 12, 13, 23, 59, 59, 123456),
            datetime.timedelta(days=2, seconds=3600, microseconds=500),
            [1, None, 3],
            {"a": 10, "b": None},
            ("nested", 42),
        ),
        (
            False,
            -128,
            -32768,
            -1,
            0,
            float("inf"),
            float("-inf"),
            Decimal("-0.0001"),
            "",
            bytearray(b"xyz"),
            datetime.date(1970, 1, 1),
            datetime.datetime(2026, 1, 1, 0, 0, 0),
            datetime.timedelta(0),
            [],
            {},
            Row(k="from_row", v=None),
        ),
        tuple([None] * len(schema.fields)),
    ]

    fast_df = spark.createDataFrame(rows, schema=schema)
    assert "LocalTableScan" in _plan_str(fast_df)
    fast_res = fast_df.collect()

    with sparky.with_conf(spark, {LOCAL_RELATION_ENABLED_CONF: "false"}):
        stock_df = spark.createDataFrame(rows, schema=schema)
        assert "ExistingRDD" in _plan_str(stock_df)
        stock_res = stock_df.collect()

    assert fast_df.schema == stock_df.schema
    assert fast_res == stock_res


def test_nan_float_round_trip(spark):
    df = spark.createDataFrame([(float("nan"),)], "v double")
    assert "LocalTableScan" in _plan_str(df)
    val = df.collect()[0]["v"]
    assert math.isnan(val)


def test_empty_and_zero_column_dataframes(spark):
    schema = T.StructType([T.StructField("id", T.LongType(), False)])
    empty_df = spark.createDataFrame([], schema=schema)
    assert "LocalTableScan" in _plan_str(empty_df)
    assert empty_df.schema == schema
    assert empty_df.collect() == []

    zero_col = spark.createDataFrame([(), (), ()], schema=T.StructType([]))
    assert "LocalTableScan" in _plan_str(zero_col)
    assert zero_col.count() == 3


def test_scalar_datatype_and_ddl_and_inferred_dicts(spark):
    scalar_df = spark.createDataFrame([10, 20, None], T.IntegerType())
    assert "LocalTableScan" in _plan_str(scalar_df)
    assert [r.value for r in scalar_df.collect()] == [10, 20, None]

    ddl_df = spark.createDataFrame([(1, "x")], "id int, tag string")
    assert "LocalTableScan" in _plan_str(ddl_df)
    assert ddl_df.collect() == [Row(id=1, tag="x")]

    row_df = spark.createDataFrame([Row(a=1, b="ok"), Row(a=2, b="yes")])
    assert "LocalTableScan" in _plan_str(row_df)
    assert row_df.collect() == [Row(a=1, b="ok"), Row(a=2, b="yes")]

    dict_df = spark.createDataFrame([{"x": 1, "y": "a"}, {"x": 2, "y": "b"}])
    assert "LocalTableScan" in _plan_str(dict_df)
    assert sorted((r.x, r.y) for r in dict_df.collect()) == [(1, "a"), (2, "b")]


def test_generator_within_and_above_max_rows(spark):
    stats = sparky.local_relation_stats(spark)
    stats.reset()

    small_gen = ((i, f"v{i}") for i in range(5))
    df_small = spark.createDataFrame(small_gen, ["id", "v"])
    assert "LocalTableScan" in _plan_str(df_small)
    assert df_small.count() == 5
    assert stats.hits == 1

    with sparky.with_conf(spark, {LOCAL_RELATION_MAX_ROWS_CONF: "3"}):
        big_gen = ((i, f"v{i}") for i in range(7))
        df_big = spark.createDataFrame(big_gen, ["id", "v"])
        assert "ExistingRDD" in _plan_str(df_big)
        assert sorted(r.id for r in df_big.collect()) == list(range(7))
        assert stats.fallbacks == 1


def test_max_bytes_fallback_and_rdd_passthrough(spark):
    stats = sparky.local_relation_stats(spark)
    stats.reset()

    with sparky.with_conf(spark, {LOCAL_RELATION_MAX_BYTES_CONF: "10"}):
        df = spark.createDataFrame([(1, "a" * 100)], ["id", "payload"])
        assert "ExistingRDD" in _plan_str(df)
        assert df.collect() == [Row(id=1, payload="a" * 100)]
        assert stats.fallbacks == 1

    rdd = spark.sparkContext.parallelize([(1, "from_rdd")])
    rdd_df = spark.createDataFrame(rdd, ["id", "src"])
    assert "ExistingRDD" in _plan_str(rdd_df)
    assert rdd_df.collect() == [Row(id=1, src="from_rdd")]


def test_verify_schema_errors_propagate(spark):
    schema = T.StructType([T.StructField("id", T.IntegerType(), False)])
    with pytest.raises(PySparkTypeError):
        spark.createDataFrame([("not_an_int",)], schema=schema, verifySchema=True)


def test_new_session_inherits_hook(spark):
    child = spark.newSession()
    df = child.createDataFrame([(42, "child")], ["id", "name"])
    assert "LocalTableScan" in _plan_str(df)
    assert df.collect() == [Row(id=42, name="child")]
