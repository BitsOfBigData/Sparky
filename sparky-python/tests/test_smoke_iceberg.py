"""Smoke test validating Apache Iceberg + Sparky patchedEngine + v2 catalog isolation."""

from __future__ import annotations

import pytest
from pyspark.testing import assertDataFrameEqual

import sparky_pyspark as sparky
from sparky_pyspark import SparkySession


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = str(tmp_path_factory.mktemp("iceberg_wh"))
    s = (
        SparkySession.builder
        .appName("sparky-py-smoke-iceberg")
        .profile("patchedEngine", components=["iceberg"])
        .with_iceberg(catalog="local", warehouse=warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def test_iceberg_merge_update_delete_and_v2_isolation(spark):
    assert SparkySession.profile_of(spark) == "patchedEngine"
    with sparky.isolated(spark):
        spark.sql("CREATE NAMESPACE IF NOT EXISTS local.sales")
        spark.sql(
            """
            CREATE TABLE local.sales.orders (
                id STRING,
                region STRING,
                amount BIGINT
            ) USING iceberg
            PARTITIONED BY (region)
            """
        )
        spark.sql("INSERT INTO local.sales.orders VALUES ('o1', 'EU', 100), ('o2', 'US', 200)")
        spark.sql("UPDATE local.sales.orders SET amount = 150 WHERE id = 'o1'")
        spark.sql("DELETE FROM local.sales.orders WHERE id = 'o2'")

        updates = spark.createDataFrame([("o1", "EU", 175), ("o3", "EU", 50)], ["id", "region", "amount"])
        updates.createOrReplaceTempView("src_updates")
        spark.sql(
            """
            MERGE INTO local.sales.orders t
            USING src_updates s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET t.amount = s.amount
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        with sparky.assert_single_stage(spark) as m:
            actual = spark.sql("SELECT id, region, amount FROM local.sales.orders ORDER BY id")
            expected = spark.createDataFrame([("o1", "EU", 175), ("o3", "EU", 50)], ["id", "region", "amount"])
            assertDataFrameEqual(actual, expected)
        assert m.counts is not None and m.counts.inline_jobs > 0

    # Verify v2 catalog table & namespace were cleaned up by sparky.isolated(spark)
    ns_rows = [r[0] for r in spark.sql("SHOW NAMESPACES IN local").collect()]
    assert "sales" not in ns_rows
