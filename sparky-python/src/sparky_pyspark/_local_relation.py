"""Fast-path converting small PySpark createDataFrame() inputs directly into JVM LocalRelations.

In stock PySpark, `spark.createDataFrame(python_rows, schema)` serializes rows to a temp file
(`ParallelCollectionRDD`), wraps them in a `PythonRDD` that round-trips through `pyspark.daemon`
on every evaluation, unpickles with Pyrolite, and builds a `LogicalRDD` (`Scan ExistingRDD`).
For typical unit-test inputs (a handful to a few thousand rows), this adds ~45-70 ms per
DataFrame evaluation.

When `spark.sparky.python.localRelation.enabled` is `"true"` (default on `planRewrites` and
`patchedEngine` profiles), this hook intercepts local Python iterables in `_create_dataframe`,
runs PySpark's exact schema inference / type verification / `toInternal` conversion, sends the
pickled internal rows directly to `PyLocalRelationBridge.fromPickledRows`, and returns a
`LocalRelation`-backed DataFrame (`LocalTableScan`). Any RDD input, input exceeding `maxRows` /
`maxBytes`, or unsupported serialization edge case falls back transparently to stock PySpark.
"""

from __future__ import annotations

import itertools
import pickle
import types
from dataclasses import dataclass
from typing import Any, Iterable, List, Optional, Tuple, Union

from pyspark.errors import PySparkTypeError, PySparkValueError
from pyspark.serializers import pickle_protocol
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DataType,
    StructType,
    VariantVal,
    _create_converter,
    _make_type_verifier,
)
from pyspark.sql.utils import is_remote_only

LOCAL_RELATION_ENABLED_CONF = "spark.sparky.python.localRelation.enabled"
LOCAL_RELATION_MAX_ROWS_CONF = "spark.sparky.python.localRelation.maxRows"
LOCAL_RELATION_MAX_BYTES_CONF = "spark.sparky.python.localRelation.maxBytes"

DEFAULT_MAX_ROWS = 10_000
DEFAULT_MAX_BYTES = 4 * 1024 * 1024  # 4 MiB


@dataclass
class LocalRelationStats:
    """Counters for `createDataFrame` → `LocalRelation` interceptions on a session."""

    hits: int = 0
    fallbacks: int = 0

    def reset(self) -> None:
        self.hits = 0
        self.fallbacks = 0


def local_relation_stats(spark: SparkSession) -> LocalRelationStats:
    """Return (or create) the `LocalRelationStats` attached to `spark`."""
    stats = getattr(spark, "_sparky_local_relation_stats", None)
    if stats is None:
        stats = LocalRelationStats()
        setattr(spark, "_sparky_local_relation_stats", stats)
    return stats


def _is_enabled(spark: SparkSession) -> bool:
    try:
        return spark.conf.get(LOCAL_RELATION_ENABLED_CONF, "false").strip().lower() == "true"
    except Exception:
        return False


def _int_conf(spark: SparkSession, key: str, default: int) -> int:
    try:
        raw = spark.conf.get(key, str(default))
        return int(raw)
    except Exception:
        return default


def _bridge_module(spark: SparkSession) -> Any:
    cached = getattr(spark, "_sparky_local_relation_bridge", None)
    if cached is None:
        jvm = spark._jvm
        cached = getattr(
            getattr(jvm, "org.apache.spark.sql.sparky.PyLocalRelationBridge$"),
            "MODULE$",
        )
        setattr(spark, "_sparky_local_relation_bridge", cached)
    return cached


def _convert_local_to_internal(
    spark: SparkSession,
    rows: List[Any],
    schema: Optional[Union[DataType, List[str], Tuple[str, ...]]],
    verify_schema: bool,
) -> Tuple[List[Any], StructType]:
    """Run PySpark's exact schema inference, verification, and `toInternal` conversion."""
    effective_schema: Optional[Union[DataType, List[str], Tuple[str, ...]]] = schema
    if isinstance(schema, StructType):
        verify_func = _make_type_verifier(schema) if verify_schema else (lambda _: True)
        prepared = []
        for obj in rows:
            verify_func(obj)
            prepared.append(obj)
    elif isinstance(schema, DataType):
        data_type = schema
        effective_schema = StructType().add("value", data_type)
        verify_func = (
            _make_type_verifier(data_type, name="field value")
            if verify_schema
            else (lambda _: True)
        )
        prepared = []
        for obj in rows:
            verify_func(obj)
            prepared.append((obj,))
    else:
        prepared = rows

    if any(isinstance(d, VariantVal) for d in prepared):
        raise PySparkValueError("Rows cannot be of type VariantVal")

    if effective_schema is None or isinstance(effective_schema, (list, tuple)):
        struct = spark._inferSchemaFromList(prepared, names=effective_schema)
        converter = _create_converter(struct)
        tupled_data = map(converter, prepared)
        if isinstance(effective_schema, (list, tuple)):
            for i, name in enumerate(effective_schema):
                struct.fields[i].name = name
                struct.names[i] = name
    elif isinstance(effective_schema, StructType):
        struct = effective_schema
        converter = _create_converter(struct)
        tupled_data = map(converter, prepared)
    else:
        raise PySparkTypeError(
            errorClass="NOT_EXPECTED_TYPE",
            messageParameters={
                "arg_name": "schema",
                "expected_type": "list, None or StructType",
                "arg_type": type(effective_schema).__name__,
            },
        )

    internal_data = [struct.toInternal(row) for row in tupled_data]
    return internal_data, struct


def install_local_relation_hook(spark: SparkSession) -> None:
    """Install the `createDataFrame` → `LocalRelation` hook on `spark` (and child `newSession()`s)."""
    if getattr(spark, "_sparky_local_relation_installed", False):
        return

    original_create_dataframe = spark._create_dataframe
    original_new_session = spark.newSession
    stats = local_relation_stats(spark)

    def _sparky_create_dataframe(
        self: SparkSession,
        data: Any,
        schema: Optional[Union[DataType, List[str]]],
        samplingRatio: Optional[float],
        verifySchema: bool,
    ) -> DataFrame:
        if not _is_enabled(self):
            return original_create_dataframe(data, schema, samplingRatio, verifySchema)

        if not is_remote_only():
            from pyspark.core.rdd import RDD

            if isinstance(data, RDD):
                return original_create_dataframe(data, schema, samplingRatio, verifySchema)

        max_rows = _int_conf(self, LOCAL_RELATION_MAX_ROWS_CONF, DEFAULT_MAX_ROWS)
        max_bytes = _int_conf(self, LOCAL_RELATION_MAX_BYTES_CONF, DEFAULT_MAX_BYTES)
        if max_rows < 0 or max_bytes < 0:
            return original_create_dataframe(data, schema, samplingRatio, verifySchema)

        # Materialize up to max_rows + 1 without exhausting larger generators.
        if isinstance(data, (list, tuple)):
            if len(data) > max_rows:
                stats.fallbacks += 1
                return original_create_dataframe(data, schema, samplingRatio, verifySchema)
            rows = list(data)
        else:
            it = iter(data)
            rows = list(itertools.islice(it, max_rows + 1))
            if len(rows) > max_rows:
                stats.fallbacks += 1
                return original_create_dataframe(
                    itertools.chain(rows, it), schema, samplingRatio, verifySchema
                )

        # Schema inference / verification errors MUST propagate directly (not fall back).
        internal_data, struct = _convert_local_to_internal(self, rows, schema, verifySchema)

        try:
            if not internal_data:
                payload = b""
            else:
                payload = pickle.dumps(internal_data, protocol=pickle_protocol)
                if len(payload) > max_bytes:
                    stats.fallbacks += 1
                    return original_create_dataframe(rows, schema, samplingRatio, verifySchema)

            bridge = _bridge_module(self)
            jdf = bridge.fromPickledRows(self._jsparkSession, payload, struct.json())
            df = DataFrame(jdf, self)
            df._schema = struct
            stats.hits += 1
            return df
        except Exception:
            stats.fallbacks += 1
            return original_create_dataframe(rows, schema, samplingRatio, verifySchema)

    def _sparky_new_session(self: SparkSession) -> SparkSession:
        child = original_new_session()
        install_local_relation_hook(child)
        return child

    spark._create_dataframe = types.MethodType(_sparky_create_dataframe, spark)  # type: ignore[method-assign]
    spark.newSession = types.MethodType(_sparky_new_session, spark)  # type: ignore[method-assign]
    setattr(spark, "_sparky_local_relation_installed", True)
