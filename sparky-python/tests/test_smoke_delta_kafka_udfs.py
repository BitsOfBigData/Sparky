"""Smoke test validating all Py4J / JVM / UDF / Delta / Kafka / foreachBatch integration points."""

from __future__ import annotations

import json
import pandas as pd
import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.testing import assertDataFrameEqual

import sparky_pyspark as sparky
from sparky_pyspark import InMemoryKafka, SparkySession


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkySession.builder
        .appName("sparky-py-smoke-delta")
        .profile("patchedEngine", components=["delta"])
        .with_delta_pip()
        .with_kafka()
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def test_active_session_and_inline_context(spark):
    assert SparkySession.profile_of(spark) == "patchedEngine"
    assert SparkSession.getActiveSession() is spark
    assert SparkSession.builder.getOrCreate() is spark
    assert "InlineSparkContext" in spark._jsparkSession.sparkContext().getClass().getName()


def test_python_udf_and_pandas_udf_and_broadcast(spark):
    with sparky.isolated(spark):
        bc = spark.sparkContext.broadcast({"a": 10, "b": 20})

        @F.udf(T.LongType())
        def add_bonus(k: str, v: int) -> int:
            return v + bc.value.get(k, 0)

        @F.pandas_udf(T.DoubleType())
        def double_plus_one(s: pd.Series) -> pd.Series:
            return s.astype("float64") * 2.0 + 1.0

        df = spark.createDataFrame([("a", 5), ("b", 3), ("c", 2)], ["k", "v"])
        out = (
            df.withColumn("with_bonus", add_bonus("k", "v"))
            .withColumn("scaled", double_plus_one("with_bonus"))
            .orderBy("k")
        )
        expected = spark.createDataFrame(
            [("a", 5, 15, 31.0), ("b", 3, 23, 47.0), ("c", 2, 2, 5.0)],
            ["k", "v", "with_bonus", "scaled"],
        )
        assertDataFrameEqual(out, expected)


def test_delta_merge_and_isolation(spark, tmp_path):
    table_path = str(tmp_path / "orders_delta")
    with sparky.isolated(spark):
        init = spark.createDataFrame([("o1", 100), ("o2", 50)], ["order_id", "amount"])
        init.write.format("delta").mode("overwrite").save(table_path)

        updates = spark.createDataFrame([("o1", 120), ("o3", 75)], ["order_id", "amount"])
        dt = DeltaTable.forPath(spark, table_path)
        (
            dt.alias("t")
            .merge(updates.alias("s"), "t.order_id = s.order_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        spark.createDataFrame([(1,)], ["x"]).createOrReplaceTempView("leak_view")
        assert spark.catalog.tableExists("leak_view")

    assert not spark.catalog.tableExists("leak_view")
    actual = spark.read.format("delta").load(table_path).orderBy("order_id")
    expected = spark.createDataFrame([("o1", 120), ("o2", 50), ("o3", 75)], ["order_id", "amount"])
    assertDataFrameEqual(actual, expected)


def test_kafka_streaming_foreach_batch_delta_merge(spark, tmp_path):
    table_path = str(tmp_path / "stream_orders")
    chk_path = str(tmp_path / "chk")

    with sparky.isolated(spark), InMemoryKafka.new_broker(spark) as kafka:
        kafka.create_topic("orders-in")
        kafka.send("orders-in", json.dumps({"id": "o1", "amount": 100}), key="o1")
        kafka.send("orders-in", json.dumps({"id": "o2", "amount": 50}), key="o2")

        schema = T.StructType(
            [
                T.StructField("id", T.StringType(), False),
                T.StructField("amount", T.LongType(), False),
            ]
        )

        def upsert_batch(batch_df, batch_id: int) -> None:
            parsed = (
                batch_df.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
                .select("d.*")
                .groupBy("id")
                .agg(F.sum("amount").alias("amount"))
            )
            if not DeltaTable.isDeltaTable(spark, table_path):
                parsed.write.format("delta").mode("overwrite").save(table_path)
            else:
                dt = DeltaTable.forPath(spark, table_path)
                (
                    dt.alias("t")
                    .merge(parsed.alias("s"), "t.id = s.id")
                    .whenMatchedUpdate(set={"amount": "t.amount + s.amount"})
                    .whenNotMatchedInsertAll()
                    .execute()
                )

        def run_once():
            q = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
                .option("subscribe", "orders-in")
                .option("startingOffsets", "earliest")
                .load()
                .writeStream.foreachBatch(upsert_batch)
                .option("checkpointLocation", chk_path)
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()

        run_once()
        # Second batch updates o1 and inserts o3
        kafka.send("orders-in", json.dumps({"id": "o1", "amount": 40}), key="o1")
        kafka.send("orders-in", json.dumps({"id": "o3", "amount": 90}), key="o3")
        run_once()

        actual = spark.read.format("delta").load(table_path).orderBy("id")
        expected = spark.createDataFrame([("o1", 140), ("o2", 50), ("o3", 90)], ["id", "amount"])
        assertDataFrameEqual(actual, expected)
