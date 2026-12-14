"""Job / stage / inline-execution stats backed by JVM `JobStats`."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator, Optional

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class JobCounts:
    jobs: int
    stages: int
    tasks: int
    multi_stage_jobs: int
    inline_jobs: int

    @property
    def scheduler_jobs(self) -> int:
        return self.jobs - self.inline_jobs


class _Measurement:
    def __init__(self) -> None:
        self.counts: Optional[JobCounts] = None


def _to_counts(j_counts) -> JobCounts:
    return JobCounts(
        jobs=int(j_counts.jobs()),
        stages=int(j_counts.stages()),
        tasks=int(j_counts.tasks()),
        multi_stage_jobs=int(j_counts.multiStageJobs()),
        inline_jobs=int(j_counts.inlineJobs()),
    )


def job_stats(spark: SparkSession) -> JobCounts:
    """Return cumulative Spark job/stage/task/inline counts for this SparkContext."""
    jvm = spark._jvm
    mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.JobStats$"), "MODULE$")
    stats = mod.of(spark._jsparkSession.sparkContext())
    return _to_counts(stats.snapshot())


@contextmanager
def measure_jobs(spark: SparkSession) -> Iterator[_Measurement]:
    """Measure Spark jobs, stages, tasks, and inline jobs executed inside the `with` block."""
    jvm = spark._jvm
    mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.JobStats$"), "MODULE$")
    stats = mod.of(spark._jsparkSession.sparkContext())
    before = _to_counts(stats.snapshot())
    result = _Measurement()
    try:
        yield result
    finally:
        after = _to_counts(stats.snapshot())
        result.counts = JobCounts(
            jobs=after.jobs - before.jobs,
            stages=after.stages - before.stages,
            tasks=after.tasks - before.tasks,
            multi_stage_jobs=after.multi_stage_jobs - before.multi_stage_jobs,
            inline_jobs=after.inline_jobs - before.inline_jobs,
        )


@contextmanager
def assert_single_stage(spark: SparkSession) -> Iterator[_Measurement]:
    """Assert that every Spark job inside the block ran in at most one stage (when rewriting is on)."""
    with measure_jobs(spark) as m:
        yield m
    profile = spark.conf.get("spark.sparky.profile", None)
    if profile in ("planRewrites", "patchedEngine") and m.counts is not None:
        assert m.counts.multi_stage_jobs == 0, (
            f"Expected all jobs to run in a single stage under profile '{profile}', "
            f"but saw {m.counts.multi_stage_jobs} multi-stage job(s) ({m.counts})."
        )
