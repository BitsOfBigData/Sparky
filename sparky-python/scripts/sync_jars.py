#!/usr/bin/env python3
"""Copy compiled Sparky JARs from the sbt repository into sparky_pyspark/jars/spark-<line>/."""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path
from typing import List, Tuple

REPO_ROOT = Path(__file__).resolve().parents[2]
JARS_ROOT = Path(__file__).resolve().parents[1] / "src" / "sparky_pyspark" / "jars"

# PySpark 3.5 on PyPI ships Scala 2.12; PySpark 4.x ships Scala 2.13.
SUPPORTED_LINES: Tuple[Tuple[str, str], ...] = (
    ("3.5", "2.12"),
    ("4.0", "2.13"),
    ("4.1", "2.13"),
    ("4.2", "2.13"),
)

MODULES: Tuple[Tuple[str, str], ...] = (
    ("sparky-core", "sparky-core"),
    ("sparky-libs/delta-lake", "sparky-delta-lake"),
    ("sparky-libs/iceberg", "sparky-iceberg"),
    ("sparky-libs/kafka", "sparky-kafka"),
    ("sparky-testkit", "sparky-testkit"),
)


def target_dir_for(module_rel: str, spark_line: str, scala_bin: str) -> Path:
    return REPO_ROOT / module_rel / "target" / f"spark-{spark_line}" / f"scala-{scala_bin}"


def find_jar(module_rel: str, spark_line: str, scala_bin: str, module_name: str) -> Path:
    target_dir = target_dir_for(module_rel, spark_line, scala_bin)
    prefix = f"{module_name}-spark_{spark_line}_{scala_bin}"
    candidates = sorted(
        p
        for p in target_dir.glob(f"{prefix}-*.jar")
        if not p.name.endswith(("-tests.jar", "-sources.jar", "-javadoc.jar"))
    )
    if not candidates:
        sbt_cmd = (
            f'sbt -Dspark.line={spark_line} "++2.12.20; packageBin"'
            if scala_bin == "2.12"
            else f"sbt -Dspark.line={spark_line} packageBin"
        )
        raise FileNotFoundError(
            f"No JAR matching {prefix}-*.jar in {target_dir}. "
            f"Run `{sbt_cmd}` in the repo root first."
        )
    # Prefer the newest built JAR (e.g. SNAPSHOT built just now over an older release jar)
    return max(candidates, key=lambda p: p.stat().st_mtime)


def has_built_core(spark_line: str, scala_bin: str) -> bool:
    d = target_dir_for("sparky-core", spark_line, scala_bin)
    if not d.is_dir():
        return False
    prefix = f"sparky-core-spark_{spark_line}_{scala_bin}"
    return any(
        not p.name.endswith(("-tests.jar", "-sources.jar", "-javadoc.jar"))
        for p in d.glob(f"{prefix}-*.jar")
    )


def sync_line(spark_line: str, scala_bin: str) -> None:
    dest_dir = JARS_ROOT / f"spark-{spark_line}"
    dest_dir.mkdir(parents=True, exist_ok=True)
    for old in dest_dir.glob("*.jar"):
        old.unlink()
    for module_rel, module_name in MODULES:
        src = find_jar(module_rel, spark_line, scala_bin, module_name)
        prefix = f"{module_name}-spark_{spark_line}_{scala_bin}"
        dst = dest_dir / f"{prefix}.jar"
        shutil.copy2(src, dst)
        print(f"Copied {src.relative_to(REPO_ROOT)} -> {dst.relative_to(REPO_ROOT)} ({dst.stat().st_size // 1024} KB)")


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync compiled Sparky JARs into sparky_pyspark/jars/.")
    parser.add_argument(
        "--lines",
        help="Comma-separated Spark lines to sync (e.g. 3.5,4.0,4.1,4.2). Defaults to all built lines.",
    )
    args = parser.parse_args()

    line_map = dict(SUPPORTED_LINES)
    if args.lines:
        requested: List[Tuple[str, str]] = []
        for raw in args.lines.split(","):
            line = raw.strip()
            if not line:
                continue
            if line not in line_map:
                raise ValueError(f"Unsupported Spark line '{line}'. Supported: {', '.join(line_map)}")
            requested.append((line, line_map[line]))
    else:
        requested = [(line, scala) for line, scala in SUPPORTED_LINES if has_built_core(line, scala)]
        if not requested:
            raise FileNotFoundError(
                "No built Sparky JARs found under sparky-core/target/spark-*/. "
                "Run `sbt packageBin` (or `sbt -Dspark.line=<line> packageBin`) in the repo root first."
            )

    for line, scala in requested:
        sync_line(line, scala)
    return 0


if __name__ == "__main__":
    sys.exit(main())
