"""PySpark names that moved or appeared between 3.5 and 4.x."""

from __future__ import annotations

from pyspark.errors import PySparkTypeError

try:  # PySpark 4
    from pyspark.core.context import SparkContext
    from pyspark.core.rdd import RDD
except ImportError:  # PySpark 3.5
    from pyspark.context import SparkContext
    from pyspark.rdd import RDD

try:
    from pyspark.sql.types import VariantVal
except ImportError:  # no VARIANT type in PySpark 3.5
    VariantVal = None


def schema_type_error(schema: object) -> PySparkTypeError:
    """The error `createDataFrame` raises for a schema of the wrong type."""
    params = {"arg_name": "schema", "arg_type": type(schema).__name__}
    try:
        return PySparkTypeError(
            errorClass="NOT_EXPECTED_TYPE",
            messageParameters={**params, "expected_type": "list, None or StructType"},
        )
    except TypeError:  # PySpark 3.5: other keyword names and another error class
        return PySparkTypeError(error_class="NOT_LIST_OR_NONE_OR_STRUCT", message_parameters=params)


__all__ = ["RDD", "SparkContext", "VariantVal", "schema_type_error"]
