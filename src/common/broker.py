"""Partitioned Distributed Event Broker (Kafka / Azure Event Hubs abstraction)."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List


@dataclass
class EventRecord:
    topic: str
    partition: int
    offset: int
    key: str
    payload: Dict[str, Any]
    timestamp: float = field(default_factory=time.time)


class PartitionedEventBroker:
    """In-process multi-partition event broker mirroring Kafka / Event Hubs semantics."""

    def __init__(self, num_partitions: int = 8, max_partition_size: int = 100_000):
        self.num_partitions = num_partitions
        self._max_partition_size = max_partition_size
        self._lock = threading.RLock()
        self._topics: Dict[str, List[Deque[EventRecord]]] = {}
        self._offsets: Dict[str, List[int]] = {}
        self._consumer_offsets: Dict[str, Dict[str, Dict[int, int]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(int))
        )
        self._subscribers: Dict[str, List[Callable[[EventRecord], None]]] = defaultdict(list)
        self.dlq: List[Dict[str, Any]] = []
        self.total_published = 0
        self.total_consumed = 0

    def _ensure_topic(self, topic: str) -> None:
        if topic not in self._topics:
            self._topics[topic] = [
                deque(maxlen=self._max_partition_size) for _ in range(self.num_partitions)
            ]
            self._offsets[topic] = [0 for _ in range(self.num_partitions)]

    def partition_for_key(self, key: str) -> int:
        digest = hashlib.md5(key.encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % self.num_partitions

    def publish(self, topic: str, key: str, payload: Dict[str, Any]) -> EventRecord:
        with self._lock:
            self._ensure_topic(topic)
            partition = self.partition_for_key(key)
            offset = self._offsets[topic][partition]
            self._offsets[topic][partition] = offset + 1
            record = EventRecord(
                topic=topic,
                partition=partition,
                offset=offset,
                key=key,
                payload=payload,
            )
            self._topics[topic][partition].append(record)
            self.total_published += 1
            subscribers = list(self._subscribers.get(topic, []))

        for callback in subscribers:
            try:
                callback(record)
                with self._lock:
                    self.total_consumed += 1
            except Exception as exc:
                with self._lock:
                    self.dlq.append({"record": record, "error": str(exc), "ts": time.time()})

        return record

    def subscribe(self, topic: str, callback: Callable[[EventRecord], None]) -> None:
        with self._lock:
            self._ensure_topic(topic)
            self._subscribers[topic].append(callback)

    def poll(self, topic: str, consumer_group: str, max_records: int = 100) -> List[EventRecord]:
        with self._lock:
            self._ensure_topic(topic)
            batch: List[EventRecord] = []
            for p in range(self.num_partitions):
                last_offset = self._consumer_offsets[consumer_group][topic][p]
                for record in self._topics[topic][p]:
                    if record.offset >= last_offset:
                        batch.append(record)
                        self._consumer_offsets[consumer_group][topic][p] = record.offset + 1
                        self.total_consumed += 1
                        if len(batch) >= max_records:
                            return batch
            return batch

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "num_partitions": self.num_partitions,
                "total_published": self.total_published,
                "total_consumed": self.total_consumed,
                "dlq_size": len(self.dlq),
                "topics": {
                    t: [len(q) for q in partitions] for t, partitions in self._topics.items()
                },
            }


class KafkaEventProducerAdapter:
    """Production adapter for Apache Kafka or Azure Event Hubs (Kafka endpoint)."""

    def __init__(self, bootstrap_servers: str, security_protocol: str = "PLAINTEXT"):
        from kafka import KafkaProducer  # type: ignore

        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            security_protocol=security_protocol,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=3,
        )

    def publish(self, topic: str, key: str, payload: Dict[str, Any]) -> None:
        self._producer.send(topic, key=key, value=payload)
        self._producer.flush()
