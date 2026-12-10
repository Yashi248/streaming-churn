"""FastAPI service: latest churn scores per customer.

Reads the `churn-scores` topic in a background consumer thread and keeps
the latest score per customer in memory. In the local demo the store is
fed directly by the streaming worker; the HTTP surface is identical.

Endpoints:
    GET /health                 liveness (no dependencies)
    GET /ready                  readiness (consumer thread alive / store warm)
    GET /scores/{customer_id}   latest score for one customer
    GET /scores?limit=N         highest-risk customers, sorted by probability
    GET /metrics                Prometheus metrics
"""

from __future__ import annotations

import json
import threading
import time
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from . import metrics as m

app = FastAPI(title="streaming-churn-api",
              description="Latest real-time churn scores per customer.")


class ScoreStore:
    """Thread-safe latest-score-per-customer store."""

    def __init__(self) -> None:
        self._scores: dict[str, dict] = {}
        self._lock = threading.Lock()
        self.updated_at: float | None = None

    def put(self, payload: dict) -> None:
        with self._lock:
            self._scores[payload["customer_id"]] = payload
            self.updated_at = time.time()

    def get(self, customer_id: str) -> dict | None:
        with self._lock:
            return self._scores.get(customer_id)

    def top_risk(self, limit: int = 10) -> list[dict]:
        with self._lock:
            ordered = sorted(self._scores.values(),
                             key=lambda s: s["churn_probability"],
                             reverse=True)
            return ordered[:limit]

    def __len__(self) -> int:
        with self._lock:
            return len(self._scores)


STORE = ScoreStore()
CONSUMER_ALIVE = threading.Event()


def consume_scores_kafka(bootstrap_servers: str, topic: str = "churn-scores",
                         group_id: str = "churn-api") -> None:
    """Background thread: consume scores into the store (real Kafka)."""
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(
        topic, bootstrap_servers=bootstrap_servers, group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest", enable_auto_commit=True)
    CONSUMER_ALIVE.set()
    for msg in consumer:
        STORE.put(msg.value)


def consume_scores_broker(broker, topic: str = "churn-scores") -> None:
    """Background thread: consume scores from the in-memory broker."""
    CONSUMER_ALIVE.set()
    while True:
        raw = broker.consume(topic, timeout=0.5)
        if raw is not None:
            STORE.put(json.loads(raw))


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/ready")
def ready() -> dict:
    if not CONSUMER_ALIVE.is_set():
        raise HTTPException(status_code=503, detail="score consumer not running")
    return {"status": "ready", "customers_tracked": len(STORE)}


@app.get("/scores/{customer_id}")
def get_score(customer_id: str) -> dict:
    payload = STORE.get(customer_id)
    if payload is None:
        m.API_SCORE_REQUESTS.labels(status="404").inc()
        raise HTTPException(status_code=404, detail="no score for customer")
    m.API_SCORE_REQUESTS.labels(status="200").inc()
    return payload


@app.get("/scores")
def list_scores(limit: int = 10) -> dict:
    m.API_SCORE_REQUESTS.labels(status="200").inc()
    return {"scores": STORE.top_risk(limit), "customers_tracked": len(STORE)}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def main() -> None:
    import argparse
    import uvicorn
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--host", default="0.0.0.0")
    args = parser.parse_args()
    thread = threading.Thread(
        target=consume_scores_kafka,
        args=(args.bootstrap_servers,), daemon=True)
    thread.start()
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
