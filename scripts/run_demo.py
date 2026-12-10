"""End-to-end demo: producer -> streaming worker -> API, no broker needed.

Uses the in-memory broker stand-in (see streaming_churn.broker) because
the build environment has no Docker/Kafka. The pipeline code is the
same code that runs against real Kafka — only the transport differs.

Usage:  python scripts/run_demo.py [--n-events 5000] [--n-customers 200]
Output: prints a transcript with measured throughput and sample scores.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from fastapi.testclient import TestClient

from streaming_churn import api
from streaming_churn.broker import InMemoryBroker
from streaming_churn.events import EventGenerator
from streaming_churn.streaming_worker import StreamingWorker

MODEL_PATH = os.path.join(os.path.dirname(__file__), "..", "models", "churn_model.txt")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n-events", type=int, default=5000)
    parser.add_argument("--n-customers", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    broker = InMemoryBroker()
    gen = EventGenerator(n_customers=args.n_customers, seed=args.seed)

    print(f"streaming-churn demo — {args.n_events} synthetic events, "
          f"{args.n_customers} customers, seed {args.seed}")
    print("transport: in-memory broker stand-in (no Kafka in this environment)")
    print()

    # 1. Produce
    t0 = time.time()
    for e in gen.generate(args.n_events):
        broker.produce("events", e.to_json())
    produce_s = time.time() - t0
    print(f"[producer] produced {args.n_events} events in {produce_s:.2f}s "
          f"({args.n_events / produce_s:,.0f} events/sec)")

    # 2. Stream-process + score
    worker = StreamingWorker(model_path=MODEL_PATH)
    t0 = time.time()
    n = worker.run_broker(broker, max_events=args.n_events)
    score_s = time.time() - t0
    print(f"[worker]   scored {n} events in {score_s:.2f}s "
          f"({n / score_s:,.0f} events/sec), "
          f"features tracked for {worker.features.n_customers} customers")

    # 3. Feed the API store from the scores topic and query it
    scored = broker.drain("churn-scores")
    for raw in scored:
        api.STORE.put(json.loads(raw))
    api.CONSUMER_ALIVE.set()
    client = TestClient(api.app)
    health = client.get("/health").json()
    top = client.get("/scores?limit=5").json()
    print(f"[api]      /health -> {health}")
    print(f"[api]      {len(scored)} scores in topic; "
          f"{top['customers_tracked']} customers tracked")
    print("[api]      top 5 highest churn risk:")
    for s in top["scores"]:
        print(f"             {s['customer_id']}  p={s['churn_probability']:.3f}  "
              f"band={s['risk_band']}  recency={s['features']['recency_days']:.0f}d  "
              f"purchases_30d={s['features']['purchase_count_30d']:.0f}")
    # A single-customer lookup
    first = top["scores"][0]["customer_id"]
    one = client.get(f"/scores/{first}").json()
    print(f"[api]      GET /scores/{first} -> p={one['churn_probability']:.3f} "
          f"({one['risk_band']})")
    print(f"[api]      GET /scores/unknown-customer -> "
          f"{client.get('/scores/unknown-customer').status_code}")
    print()
    print("demo complete — see README.md for the docker-compose / Kubernetes run.")


if __name__ == "__main__":
    main()
