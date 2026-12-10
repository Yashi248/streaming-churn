"""Tests for the streaming worker end-to-end via the in-memory broker."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from streaming_churn.broker import InMemoryBroker
from streaming_churn.events import EventGenerator
from streaming_churn.streaming_worker import StreamingWorker

MODEL_PATH = os.path.join(os.path.dirname(__file__), "..", "models", "churn_model.txt")


def test_worker_scores_events_to_output_topic():
    broker = InMemoryBroker()
    gen = EventGenerator(n_customers=50, seed=11)
    events = gen.generate(200)
    for e in events:
        broker.produce("events", e.to_json())
    worker = StreamingWorker(model_path=MODEL_PATH)
    n = worker.run_broker(broker, max_events=200)
    assert n == 200
    scored = broker.drain("churn-scores")
    assert len(scored) == 200
    import json
    payload = json.loads(scored[0])
    assert 0.0 <= payload["churn_probability"] <= 1.0
    assert payload["risk_band"] in ("low", "medium", "high")
    assert payload["customer_id"] in {e.customer_id for e in events}


def test_worker_ranks_at_risk_customers_higher():
    broker = InMemoryBroker()
    worker = StreamingWorker(model_path=MODEL_PATH)
    # An at-risk customer: no purchases for 45 days, support contacts, cancels.
    base = 1_700_000_000.0
    from streaming_churn.events import Event
    seq = [
        Event("e1", "risky", "purchase", 40.0, "app", base),
        Event("e2", "risky", "support_contact", 0.0, "app", base + 40 * 86400),
        Event("e3", "risky", "cancel", 0.0, "app", base + 44 * 86400),
        Event("e4", "risky", "view", 0.0, "app", base + 45 * 86400),
        Event("e5", "healthy", "purchase", 55.0, "app", base + 44 * 86400),
        Event("e6", "healthy", "purchase", 60.0, "app", base + 45 * 86400),
    ]
    for e in seq:
        broker.produce("events", e.to_json())
    worker.run_broker(broker, max_events=len(seq))
    import json
    scores = {json.loads(s)["customer_id"]: json.loads(s)["churn_probability"]
              for s in broker.drain("churn-scores")}
    assert scores["risky"] > scores["healthy"]
    # Calibrated model: risky scores ~0.25 vs healthy ~0.05 — separation,
    # not an absolute 0.5 threshold, is the meaningful assertion.
    assert scores["risky"] > 0.2
    assert scores["healthy"] < 0.1
