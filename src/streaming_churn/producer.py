"""Synthetic event producer -> Kafka topic `events`.

Usage:
    python -m streaming_churn.producer --bootstrap-servers localhost:9092 \
        --rate 2000 --duration 60
"""

from __future__ import annotations

import argparse
import json
import time

from .broker import InMemoryBroker
from .events import EventGenerator


def build_producer(bootstrap_servers: str):
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )


def run(bootstrap_servers: str | None = None,
        broker: InMemoryBroker | None = None,
        rate: float = 1000.0, duration: float | None = None,
        n_customers: int = 500, seed: int = 42,
        topic: str = "events") -> int:
    """Produce synthetic events. Returns the number produced.

    Either a real Kafka broker (bootstrap_servers) or an InMemoryBroker
    (local demo / tests) must be supplied.
    """
    gen = EventGenerator(n_customers=n_customers, seed=seed)
    producer = None if broker else build_producer(bootstrap_servers)
    produced = 0
    started = time.time()
    interval = 1.0 / rate if rate > 0 else 0.0
    while True:
        if duration is not None and time.time() - started >= duration:
            break
        event = gen.next_event()
        payload = event.to_json()
        if broker is not None:
            broker.produce(topic, payload)
        else:
            producer.send(topic, value=json.loads(payload))
        produced += 1
        if interval:
            time.sleep(interval)
    if producer is not None:
        producer.flush()
        producer.close()
    return produced


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--rate", type=float, default=1000.0,
                        help="events per second")
    parser.add_argument("--duration", type=float, default=None,
                        help="seconds to run (default: forever)")
    parser.add_argument("--n-customers", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--topic", default="events")
    args = parser.parse_args()
    n = run(bootstrap_servers=args.bootstrap_servers, rate=args.rate,
            duration=args.duration, n_customers=args.n_customers,
            seed=args.seed, topic=args.topic)
    print(f"produced {n} events to topic {args.topic!r}")


if __name__ == "__main__":
    main()
