#!/usr/bin/env python3
"""Copy compiled Sparky JARs from the sbt repository into sparky_pyspark/jars/."""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PKG_JARS = Path(__file__).resolve().parents[1] / "src" / "sparky_pyspark" / "jars" / "spark-4.2"

MODULES = [
    ("sparky-core", "sparky-core-spark_4.2_2.13"),
    ("sparky-libs/delta-lake", "sparky-delta-lake-spark_4.2_2.13"),
    ("sparky-libs/iceberg", "sparky-iceberg-spark_4.2_2.13"),
    ("sparky-libs/kafka", "sparky-kafka-spark_4.2_2.13"),
    ("sparky-testkit", "sparky-testkit-spark_4.2_2.13"),
]


def find_jar(module_rel: str, artifact_prefix: str) -> Path:
    target_dir = REPO_ROOT / module_rel / "target" / "scala-2.13"
    candidates = sorted(
        p
        for p in target_dir.glob(f"{artifact_prefix}-*.jar")
        if not p.name.endswith(("-tests.jar", "-sources.jar", "-javadoc.jar"))
    )
    if not candidates:
        raise FileNotFoundError(
            f"No JAR matching {artifact_prefix}-*.jar in {target_dir}. "
            "Run `sbt packageBin` in the repo root first."
        )
    # Prefer the newest built JAR (e.g. SNAPSHOT built just now over an older release jar)
    return max(candidates, key=lambda p: p.stat().st_mtime)


def main() -> int:
    PKG_JARS.mkdir(parents=True, exist_ok=True)
    for old in PKG_JARS.glob("*.jar"):
        old.unlink()
    for module_rel, prefix in MODULES:
        src = find_jar(module_rel, prefix)
        dst = PKG_JARS / f"{prefix}.jar"
        shutil.copy2(src, dst)
        print(f"Copied {src.relative_to(REPO_ROOT)} -> {dst.relative_to(REPO_ROOT)} ({dst.stat().st_size // 1024} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
