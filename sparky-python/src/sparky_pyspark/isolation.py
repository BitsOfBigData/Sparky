"""Per-test session isolation and conf scoping helpers for shared PySpark sessions."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional, Sequence, Set, Tuple

from pyspark.sql import SparkSession


def _discover_v2_catalogs(spark: SparkSession) -> Tuple[str, ...]:
    """Find configured v2 catalogs (e.g. Iceberg catalogs like `local`), excluding `spark_catalog`."""
    prefix = "spark.sql.catalog."
    catalogs: Set[str] = set()
    for key in spark.sparkContext.getConf().getAll():
        k = key[0]
        if k.startswith(prefix):
            rest = k[len(prefix):]
            if "." not in rest and rest != "spark_catalog":
                catalogs.add(rest)
    return tuple(sorted(catalogs))


def _snapshot_v2_catalog(spark: SparkSession, catalog: str) -> Tuple[Set[str], Set[Tuple[str, str]]]:
    namespaces: Set[str] = set()
    tables: Set[Tuple[str, str]] = set()
    try:
        ns_rows = spark.sql(f"SHOW NAMESPACES IN `{catalog}`").collect()
    except Exception:
        return namespaces, tables
    for row in ns_rows:
        ns = str(row[0])
        namespaces.add(ns)
        try:
            tbl_rows = spark.sql(f"SHOW TABLES IN `{catalog}`.`{ns}`").collect()
            for t in tbl_rows:
                tables.add((ns, str(t["tableName"])))
        except Exception:
            pass
    return namespaces, tables


def _restore_v2_catalog(
    spark: SparkSession,
    catalog: str,
    before: Tuple[Set[str], Set[Tuple[str, str]]],
) -> None:
    before_ns, before_tables = before
    now_ns, now_tables = _snapshot_v2_catalog(spark, catalog)
    for ns, tbl in sorted(now_tables - before_tables):
        spark.sql(f"DROP TABLE IF EXISTS `{catalog}`.`{ns}`.`{tbl}`")
    for ns in sorted(now_ns - before_ns, reverse=True):
        spark.sql(f"DROP NAMESPACE IF EXISTS `{catalog}`.`{ns}` CASCADE")


@contextmanager
def isolated(
    spark: SparkSession,
    *,
    restore_conf: bool = True,
    drop_catalog_objects: bool = True,
    stop_streams: bool = True,
    clear_caches: bool = True,
    v2_catalogs: Optional[Sequence[str]] = None,
) -> Iterator[None]:
    """Undo everything a test did to a shared `SparkSession` on exit.

    - Stops active streaming queries.
    - Drops temp views, global temp views, temp functions, tables, and databases added during the test
      (both default `spark_catalog` via JVM `Isolation` AND configured v2/Iceberg catalogs).
    - Restores runtime `spark.conf` settings.
    - Clears Spark and Delta caches.
    """
    jvm = spark._jvm
    iso_mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.testkit.Isolation$"), "MODULE$")
    opts_cls = getattr(jvm, "com.bitsofbigdata.sparky.testkit.Isolation$Options")
    j_opts = opts_cls(restore_conf, drop_catalog_objects, stop_streams, clear_caches)
    j_snap = iso_mod.snapshot(spark._jsparkSession, j_opts)

    v2_snaps: Dict[str, Tuple[Set[str], Set[Tuple[str, str]]]] = {}
    if drop_catalog_objects:
        cats = tuple(v2_catalogs) if v2_catalogs is not None else _discover_v2_catalogs(spark)
        for cat in cats:
            v2_snaps[cat] = _snapshot_v2_catalog(spark, cat)

    try:
        yield
    finally:
        errors = []
        if drop_catalog_objects:
            for cat, snap in v2_snaps.items():
                try:
                    _restore_v2_catalog(spark, cat, snap)
                except Exception as exc:
                    errors.append(exc)
        try:
            j_snap.restore()
        except Exception as exc:
            errors.append(exc)
        if errors:
            raise errors[0]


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
