"""In-memory broker stand-in for local demos and tests.

This is NOT Kafka. It implements the same produce/consume shape the
streaming worker and API use against real Kafka (via kafka-python), so
the full pipeline — producer -> features -> scoring -> API — can be run
and demoed on a laptop with no broker installed. In docker-compose and
Kubernetes the same code runs against real Kafka; only the transport
object changes (see streaming_worker.build_consumer / build_producer).
"""

from __future__ import annotations

import queue
import threading


class InMemoryBroker:
    def __init__(self) -> None:
        self._topics: dict[str, queue.Queue] = {}
        self._lock = threading.Lock()

    def _topic(self, name: str) -> queue.Queue:
        with self._lock:
            return self._topics.setdefault(name, queue.Queue())

    def produce(self, topic: str, value: str) -> None:
        self._topic(topic).put(value)

    def consume(self, topic: str, timeout: float = 0.1) -> str | None:
        try:
            return self._topic(topic).get(timeout=timeout)
        except queue.Empty:
            return None

    def drain(self, topic: str) -> list[str]:
        out = []
        while True:
            item = self.consume(topic, timeout=0.0)
            if item is None:
                return out
            out.append(item)
