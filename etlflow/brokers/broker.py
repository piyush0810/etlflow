"""Message broker abstraction.

InMemoryBroker keeps the whole pipeline testable without infrastructure;
KafkaBroker is the production drop-in (same interface).
"""
import json
from abc import ABC, abstractmethod
from collections import defaultdict


class Broker(ABC):
    @abstractmethod
    def publish(self, topic: str, key: str, event: dict) -> None: ...

    @abstractmethod
    def consume(self, topic: str, max_events: int | None = None) -> list[dict]:
        """Drain up to max_events from the topic (micro-batch semantics)."""


class InMemoryBroker(Broker):
    name = "memory"

    def __init__(self):
        self._topics: dict[str, list[dict]] = defaultdict(list)
        self._offsets: dict[str, int] = defaultdict(int)

    def publish(self, topic: str, key: str, event: dict) -> None:
        self._topics[topic].append({"key": key, "value": event})

    def consume(self, topic: str, max_events: int | None = None) -> list[dict]:
        start = self._offsets[topic]
        end = len(self._topics[topic]) if max_events is None else min(
            start + max_events, len(self._topics[topic]))
        events = [m["value"] for m in self._topics[topic][start:end]]
        self._offsets[topic] = end   # commit
        return events

    def depth(self, topic: str) -> int:
        return len(self._topics[topic]) - self._offsets[topic]


class KafkaBroker(Broker):
    """Production broker. Requires a reachable Kafka cluster."""

    name = "kafka"

    def __init__(self, bootstrap_servers: str, group_id: str = "etlflow",
                 poll_timeout_ms: int = 2000):
        from kafka import KafkaConsumer, KafkaProducer  # lazy: optional dep
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda k: k.encode(),
            value_serializer=lambda v: json.dumps(v, default=str).encode(),
            acks="all", retries=3)
        self._consumer_kwargs = dict(
            bootstrap_servers=bootstrap_servers, group_id=group_id,
            auto_offset_reset="earliest", enable_auto_commit=False,
            consumer_timeout_ms=poll_timeout_ms,
            value_deserializer=lambda v: json.loads(v.decode()))
        self._KafkaConsumer = KafkaConsumer

    def publish(self, topic: str, key: str, event: dict) -> None:
        self._producer.send(topic, key=key, value=event)
        self._producer.flush()

    def consume(self, topic: str, max_events: int | None = None) -> list[dict]:
        consumer = self._KafkaConsumer(topic, **self._consumer_kwargs)
        events = []
        for msg in consumer:
            events.append(msg.value)
            if max_events and len(events) >= max_events:
                break
        consumer.commit()
        consumer.close()
        return events
