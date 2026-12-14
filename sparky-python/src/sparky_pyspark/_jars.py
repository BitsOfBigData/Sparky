"""Discovery of bundled Sparky JARs and Spark/Scala coordinate helpers."""

from __future__ import annotations

from pathlib import Path
from typing import List, Optional, Tuple

import pyspark

SCALA_BINARY = "2.13"
DEFAULT_ICEBERG_VERSION = "1.13.0-SNAPSHOT"
APACHE_SNAPSHOTS_REPO = "https://repository.apache.org/content/repositories/snapshots"


def spark_version() -> str:
    return pyspark.__version__


def spark_line() -> str:
    parts = spark_version().split(".")
    if len(parts) < 2:
        raise RuntimeError(f"sparky: cannot parse pyspark version '{spark_version()}'")
    return f"{parts[0]}.{parts[1]}"


def jars_dir() -> Path:
    line = spark_line()
    base = Path(__file__).resolve().parent / "jars" / f"spark-{line}"
    if not base.is_dir():
        available = sorted(p.name for p in (Path(__file__).resolve().parent / "jars").glob("spark-*")) if (Path(__file__).resolve().parent / "jars").is_dir() else []
        raise RuntimeError(
            f"sparky-pyspark does not bundle JARs for PySpark {spark_version()} (line spark-{line}). "
            f"Bundled Spark lines: {available or ['none — run scripts/sync_jars.py']}."
        )
    return base


def core_jar() -> Path:
    """JAR that MUST be on spark.driver.extraClassPath (AppClassLoader, alongside spark-core)."""
    line = spark_line()
    jar = jars_dir() / f"sparky-core-spark_{line}_{SCALA_BINARY}.jar"
    if not jar.is_file():
        raise FileNotFoundError(f"sparky: missing core JAR {jar}")
    return jar


def extension_jars() -> List[Path]:
    """Optional module JARs loaded on spark.jars (MutableURLClassLoader, alongside --packages)."""
    line = spark_line()
    names = [
        f"sparky-delta-lake-spark_{line}_{SCALA_BINARY}.jar",
        f"sparky-iceberg-spark_{line}_{SCALA_BINARY}.jar",
        f"sparky-kafka-spark_{line}_{SCALA_BINARY}.jar",
        f"sparky-testkit-spark_{line}_{SCALA_BINARY}.jar",
    ]
    return [jars_dir() / n for n in names if (jars_dir() / n).is_file()]


def delta_maven_coordinate() -> str:
    import importlib.metadata

    try:
        delta_ver = importlib.metadata.version("delta-spark")
    except importlib.metadata.PackageNotFoundError as exc:
        raise RuntimeError(
            "sparky: delta-spark is not installed. Install it with `pip install delta-spark` "
            "or pass the Maven coordinate via spark.jars.packages."
        ) from exc
    return f"io.delta:delta-spark_{spark_line()}_{SCALA_BINARY}:{delta_ver}"


def iceberg_maven_coordinate(version: Optional[str] = None) -> Tuple[str, Optional[str]]:
    ver = version or DEFAULT_ICEBERG_VERSION
    coord = f"org.apache.iceberg:iceberg-spark-runtime-{spark_line()}_{SCALA_BINARY}:{ver}"
    repo = APACHE_SNAPSHOTS_REPO if ver.endswith("-SNAPSHOT") else None
    return coord, repo


def kafka_maven_coordinate() -> str:
    return f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_BINARY}:{spark_version()}"
