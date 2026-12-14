"""Sparky for PySpark: fast Apache Spark, Delta Lake, Iceberg, and in-memory Kafka in tests."""

from ._local_relation import LocalRelationStats, local_relation_stats
from .isolation import clear_caches, isolated, stop_streams, with_conf
from .kafka import InMemoryKafka, KafkaBroker, KafkaRecord
from .session import SparkySession
from .stats import JobCounts, assert_single_stage, job_stats, measure_jobs

__all__ = [
    "InMemoryKafka",
    "JobCounts",
    "KafkaBroker",
    "KafkaRecord",
    "LocalRelationStats",
    "SparkySession",
    "assert_single_stage",
    "clear_caches",
    "isolated",
    "job_stats",
    "local_relation_stats",
    "measure_jobs",
    "stop_streams",
    "with_conf",
]
