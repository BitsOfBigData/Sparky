"""Py4J / JVM gateway bootstrapping with safe classpath and submit-arg merging."""

from __future__ import annotations

import os
import shlex
import sys
from typing import Dict, Iterable, List, Optional

from pyspark import SparkConf
from pyspark.core.context import SparkContext

from ._jars import core_jar, extension_jars


def _merge_csv(existing: Optional[str], additions: Iterable[str]) -> str:
    items: List[str] = []
    if existing:
        items.extend(p.strip() for p in existing.split(",") if p.strip())
    for item in additions:
        item = item.strip()
        if item and item not in items:
            items.append(item)
    return ",".join(items)


def _merge_classpath(existing: Optional[str], additions: Iterable[str]) -> str:
    items: List[str] = []
    if existing:
        items.extend(p for p in existing.split(os.pathsep) if p)
    for item in additions:
        if item and item not in items:
            items.append(item)
    return os.pathsep.join(items)


def _merge_submit_args_driver_cp(core_path: str) -> Optional[str]:
    """If PYSPARK_SUBMIT_ARGS already contains --driver-class-path, append core_path to it.

    In spark-submit, an explicit --driver-class-path CLI flag takes precedence over
    --conf spark.driver.extraClassPath=..., so we patch it in-place if present.
    Returns the previous PYSPARK_SUBMIT_ARGS value if modified, else None.
    """
    raw = os.environ.get("PYSPARK_SUBMIT_ARGS")
    if not raw:
        return None
    tokens = shlex.split(raw)
    modified = False
    new_tokens: List[str] = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if tok == "--driver-class-path" and i + 1 < len(tokens):
            merged = _merge_classpath(tokens[i + 1], [core_path])
            new_tokens.extend([tok, merged])
            modified = True
            i += 2
            continue
        if tok.startswith("--driver-class-path="):
            val = tok.split("=", 1)[1]
            merged = _merge_classpath(val, [core_path])
            new_tokens.append(f"--driver-class-path={merged}")
            modified = True
            i += 1
            continue
        new_tokens.append(tok)
        i += 1
    if not modified:
        return None
    os.environ["PYSPARK_SUBMIT_ARGS"] = " ".join(shlex.quote(t) for t in new_tokens)
    return raw


def ensure_sparky_gateway(options: Dict[str, str], include_sparky_jars: bool = True):
    """Ensure the Py4J JVM gateway is running with Sparky JARs on the right classloaders.

    - sparky-core goes on spark.driver.extraClassPath (AppClassLoader, alongside spark-core)
      so org.apache.spark.scheduler.InlineSparkContextBase has no split-package IllegalAccessError.
    - sparky-{delta-lake,iceberg,kafka,testkit} go on spark.jars (MutableURLClassLoader, alongside
      spark.jars.packages such as delta-spark, iceberg-spark-runtime, spark-sql-kafka-0-10).
    """
    if SparkContext._gateway is not None:
        gw = SparkContext._gateway
        if include_sparky_jars:
            _assert_sparky_loaded(gw)
        return gw

    # Ensure Python workers (UDFs / Pandas UDFs) use the active interpreter/venv by default.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    boot_opts = dict(options)
    prev_submit_args: Optional[str] = None

    if include_sparky_jars:
        core = str(core_jar())
        exts = [str(p) for p in extension_jars()]
        prev_submit_args = _merge_submit_args_driver_cp(core)
        boot_opts["spark.driver.extraClassPath"] = _merge_classpath(
            boot_opts.get("spark.driver.extraClassPath"), [core]
        )
        if exts:
            boot_opts["spark.jars"] = _merge_csv(boot_opts.get("spark.jars"), exts)

    boot_conf = SparkConf(loadDefaults=False)
    # Only forward JVM/submit-level options to launch_gateway (not every runtime SQL conf,
    # though spark-submit accepts --conf k=v cleanly). Forwarding everything that affects
    # JVM boot keeps gateway launch identical to SparkSession.builder.
    for key in (
        "spark.driver.extraClassPath",
        "spark.driver.extraJavaOptions",
        "spark.driver.memory",
        "spark.jars",
        "spark.jars.packages",
        "spark.jars.repositories",
        "spark.jars.excludes",
        "spark.jars.ivy",
        "spark.master",
        "spark.app.name",
        "spark.ui.enabled",
    ):
        if key in boot_opts:
            boot_conf.set(key, str(boot_opts[key]))

    try:
        SparkContext._ensure_initialized(conf=boot_conf)
    finally:
        if prev_submit_args is not None:
            os.environ["PYSPARK_SUBMIT_ARGS"] = prev_submit_args

    gw = SparkContext._gateway
    if gw is None:
        raise RuntimeError("sparky: failed to initialize Py4J JVM gateway")
    if include_sparky_jars:
        _assert_sparky_loaded(gw)
    return gw


def _assert_sparky_loaded(gw) -> None:
    try:
        cls = gw.jvm.java.lang.Class.forName("com.bitsofbigdata.sparky.SparkySession")
        if cls is None:
            raise ClassNotFoundError()
    except Exception as exc:
        raise RuntimeError(
            "sparky: the Py4J JVM gateway was already started without sparky-core on "
            "spark.driver.extraClassPath. Create the SparkySession before any plain "
            "SparkContext or SparkSession is initialized in this Python process."
        ) from exc


class ClassNotFoundError(Exception):
    pass
