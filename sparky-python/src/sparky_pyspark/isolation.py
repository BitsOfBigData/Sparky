"""Per-test session isolation and conf scoping helpers for shared PySpark sessions."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional

from pyspark.sql import SparkSession


@contextmanager
def isolated(
    spark: SparkSession,
    *,
    restore_conf: bool = True,
    drop_catalog_objects: bool = True,
    stop_streams: bool = True,
    clear_caches: bool = True,
) -> Iterator[None]:
    """Undo everything a test did to a shared `SparkSession` on exit.

    - Stops active streaming queries.
    - Drops temp views, global temp views, temp functions, tables, and databases added during the test
      (both `spark_catalog` and configured v2/Iceberg catalogs, directly via JVM `CatalogManager`).
    - Restores runtime `spark.conf` settings.
    - Clears Spark and Delta caches.
    """
    jvm = spark._jvm
    iso_mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.testkit.Isolation$"), "MODULE$")
    opts_cls = getattr(jvm, "com.bitsofbigdata.sparky.testkit.Isolation$Options")
    j_opts = opts_cls(restore_conf, drop_catalog_objects, stop_streams, clear_caches)
    j_snap = iso_mod.snapshot(spark._jsparkSession, j_opts)
    try:
        yield
    finally:
        j_snap.restore()


@contextmanager
def with_conf(
    spark: SparkSession,
    overrides: Optional[Dict[str, Any]] = None,
    **configs: Any,
) -> Iterator[None]:
    """Temporarily override runtime Spark SQL configs, restoring previous values on exit."""
    merged: Dict[str, Any] = {}
    if overrides:
        merged.update(overrides)
    merged.update(configs)
    before: Dict[str, Optional[str]] = {}
    for k, v in merged.items():
        before[k] = spark.conf.get(k, None)
        spark.conf.set(k, str(v))
    try:
        yield
    finally:
        for k, prev in before.items():
            if prev is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, prev)


def stop_streams(spark: SparkSession) -> None:
    for q in list(spark.streams.active):
        q.stop()


def clear_caches(spark: SparkSession) -> None:
    jvm = spark._jvm
    iso_mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.testkit.Isolation$"), "MODULE$")
    iso_mod.clearCaches(spark._jsparkSession)
