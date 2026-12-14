"""Python wrapper for Sparky's in-memory Kafka broker (`sparky-kafka`)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class KafkaRecord:
    topic: str
    partition: int
    offset: int
    timestamp: int
    key: Optional[str]
    value: Optional[str]


class KafkaBroker:
    """Handle to an isolated in-memory Kafka broker inside the Spark driver JVM."""

    def __init__(self, j_handle, jvm) -> None:
        self._j = j_handle
        self._jvm = jvm

    @property
    def bootstrap_servers(self) -> str:
        return str(self._j.bootstrapServers())

    def create_topic(
        self,
        name: str,
        partitions: Optional[int] = None,
        configs: Optional[Dict[str, str]] = None,
    ) -> None:
        if configs is not None:
            j_map = self._jvm.java.util.HashMap()
            for k, v in configs.items():
                j_map.put(str(k), str(v))
            self._j.createTopic(name, int(partitions or 1), j_map)
        elif partitions is not None:
            self._j.createTopic(name, int(partitions))
        else:
            self._j.createTopic(name)

    def delete_topic(self, name: str) -> None:
        self._j.deleteTopic(name)

    def topics(self) -> List[str]:
        return [str(t) for t in self._j.topics()]

    def send(
        self,
        topic: str,
        value: str,
        key: Optional[str] = None,
        *,
        timestamp: Optional[int] = None,
        partition: Optional[int] = None,
    ) -> Tuple[int, int]:
        """Send a UTF-8 record synchronously; returns `(partition, offset)`."""
        if partition is not None:
            ts = int(timestamp) if timestamp is not None else 0
            res = self._j.sendToPartition(topic, int(partition), key, value, ts)
        elif timestamp is not None:
            res = self._j.sendWithTimestamp(topic, key, value, int(timestamp))
        elif key is not None:
            res = self._j.sendWithKey(topic, key, value)
        else:
            res = self._j.send(topic, value)
        return int(res[0]), int(res[1])

    def send_bytes(self, topic: str, key: Optional[bytes], value: bytes) -> Tuple[int, int]:
        res = self._j.sendBytes(topic, key, value)
        return int(res[0]), int(res[1])

    def read_strings(self, topic: str) -> List[str]:
        return [str(v) for v in self._j.readStrings(topic)]

    def read_records(self, topic: str) -> List[KafkaRecord]:
        out: List[KafkaRecord] = []
        for row in self._j.readRecordArrays(topic):
            out.append(
                KafkaRecord(
                    topic=str(row[0]),
                    partition=int(row[1]),
                    offset=int(row[2]),
                    timestamp=int(row[3]),
                    key=None if row[4] is None else str(row[4]),
                    value=None if row[5] is None else str(row[5]),
                )
            )
        return out

    def reset(self) -> None:
        self._j.reset()

    def close(self) -> None:
        self._j.close()

    def __enter__(self) -> "KafkaBroker":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class InMemoryKafka:
    """Factory for isolated in-memory Kafka brokers (`sparky-kafka`)."""

    @staticmethod
    def _bridge(spark: SparkSession):
        jvm = spark._jvm
        bridge = getattr(getattr(jvm, "com.bitsofbigdata.sparky.kafka.PyKafkaBridge$"), "MODULE$")
        return bridge, jvm

    @classmethod
    def new_broker(
        cls,
        spark: SparkSession,
        configs: Optional[Dict[str, str]] = None,
    ) -> KafkaBroker:
        bridge, jvm = cls._bridge(spark)
        if configs:
            j_map = jvm.java.util.HashMap()
            for k, v in configs.items():
                j_map.put(str(k), str(v))
            return KafkaBroker(bridge.newBroker(j_map), jvm)
        return KafkaBroker(bridge.newBroker(), jvm)
