"""Streaming worker: events topic -> rolling features -> LightGBM score
-> churn-scores topic.

This is the runnable streaming path (plain Python + kafka-python). The
same feature/scoring logic runs in the PySpark Structured Streaming job
(see spark_job.py), which is the production-intended path; this worker
is what actually runs in the local docker-compose stack and in tests.

Usage:
    python -m streaming_churn.streaming_worker \
        --bootstrap-servers localhost:9092 --metrics-port 8001
"""

from __future__ import annotations

import argparse
import json
import time

from . import metrics as m
from .broker import InMemoryBroker
from .events import Event
from .features import FeatureStore
from .model import load_model, make_score_payload, score


def build_consumer(bootstrap_servers: str, topic: str, group_id: str):
    from kafka import KafkaConsumer
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )


def build_producer(bootstrap_servers: str):
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )


class StreamingWorker:
    """Consume events, maintain rolling features, score churn risk."""

    def __init__(self, model_path: str | None = None):
        self.booster = load_model(model_path) if model_path else load_model()
        self.features = FeatureStore()

    def process_event(self, event: Event) -> dict:
        """Score one event; returns the score payload."""
        started = time.time()
        try:
            vector = self.features.update(
                event.customer_id, event.event_type, event.amount, event.ts)
            prob = score(self.booster, vector)
            payload = make_score_payload(
                event.customer_id, prob, vector, event.ts)
        except Exception:
            m.SCORING_ERRORS.inc()
            raise
        finally:
            m.SCORING_LATENCY.observe(time.time() - started)
        m.EVENTS_CONSUMED.labels(event_type=event.event_type).inc()
        m.SCORES_PRODUCED.inc()
        return payload

    def run_kafka(self, bootstrap_servers: str, in_topic: str = "events",
                  out_topic: str = "churn-scores",
                  group_id: str = "churn-scoring",
                  max_events: int | None = None) -> int:
        consumer = build_consumer(bootstrap_servers, in_topic, group_id)
        producer = build_producer(bootstrap_servers)
        n = 0
        try:
            for msg in consumer:
                event = Event(**msg.value)
                payload = self.process_event(event)
                producer.send(out_topic, value=payload)
                n += 1
                if max_events is not None and n >= max_events:
                    break
        finally:
            producer.flush()
            producer.close()
            consumer.close()
        return n

    def run_broker(self, broker: InMemoryBroker, in_topic: str = "events",
                   out_topic: str = "churn-scores",
                   max_events: int | None = None,
                   idle_timeout: float = 1.0) -> int:
        """Same pipeline against the in-memory broker (demo / tests)."""
        n = 0
        idle_since = time.time()
        while True:
            raw = broker.consume(in_topic, timeout=0.1)
            if raw is None:
                if max_events is not None and n >= max_events:
                    break
                if time.time() - idle_since > idle_timeout:
                    break
                continue
            idle_since = time.time()
            event = Event.from_json(raw)
            payload = self.process_event(event)
            broker.produce(out_topic, json.dumps(payload))
            n += 1
            if max_events is not None and n >= max_events:
                break
        return n


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--in-topic", default="events")
    parser.add_argument("--out-topic", default="churn-scores")
    parser.add_argument("--group-id", default="churn-scoring")
    parser.add_argument("--model-path", default=None)
    parser.add_argument("--metrics-port", type=int, default=8001)
    parser.add_argument("--max-events", type=int, default=None)
    args = parser.parse_args()
    from prometheus_client import start_http_server
    start_http_server(args.metrics_port)
    worker = StreamingWorker(model_path=args.model_path)
    n = worker.run_kafka(args.bootstrap_servers, args.in_topic,
                         args.out_topic, args.group_id, args.max_events)
    print(f"scored {n} events")


if __name__ == "__main__":
    main()
