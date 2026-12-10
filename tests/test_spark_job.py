"""Tests for the Spark job's batch scoring (pure function, no Spark needed).

score_event_rows is the logic the Spark job runs inside foreachBatch:
it applies a micro-batch's events to the shared FeatureStore and scores
the affected customers. It must produce the same feature vectors as the
plain-Python worker (streaming_worker.py uses the same FeatureStore),
and state must accumulate across batches, since the driver holds one
store for the life of the query.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from streaming_churn.features import FeatureStore
from streaming_churn.model import load_model
from streaming_churn.spark_job import score_event_rows

MODEL_PATH = os.path.join(os.path.dirname(__file__), "..", "models", "churn_model.txt")

# The same 5 events laptop/verify.sh produces for verify-customer-001.
VERIFY_EVENTS = [
    {"event_id": "verify-1", "customer_id": "verify-customer-001", "event_type": "purchase", "amount": 49.99, "channel": "web", "ts": 1_700_000_000.0},
    {"event_id": "verify-2", "customer_id": "verify-customer-001", "event_type": "view", "amount": 0.0, "channel": "web", "ts": 1_700_000_000.0},
    {"event_id": "verify-3", "customer_id": "verify-customer-001", "event_type": "add_to_cart", "amount": 29.99, "channel": "app", "ts": 1_700_000_000.0},
    {"event_id": "verify-4", "customer_id": "verify-customer-001", "event_type": "view", "amount": 0.0, "channel": "app", "ts": 1_700_000_000.0},
    {"event_id": "verify-5", "customer_id": "verify-customer-001", "event_type": "support_contact", "amount": 0.0, "channel": "web", "ts": 1_700_000_000.0},
]


def test_verify_events_produce_one_score():
    booster = load_model(MODEL_PATH)
    store = FeatureStore()
    payloads = score_event_rows(VERIFY_EVENTS, store, booster)
    assert len(payloads) == 1
    payload = payloads[0]
    assert payload["customer_id"] == "verify-customer-001"
    assert 0.0 <= payload["churn_probability"] <= 1.0
    assert payload["risk_band"] in ("low", "medium", "high")
    assert len(payload["features"]) == 9
    # 1 purchase, 2 views, 1 cart, 1 support contact, all in the window.
    assert payload["features"]["purchase_count_30d"] == 1.0
    assert payload["features"]["view_count_7d"] == 2.0
    assert payload["features"]["support_contacts_30d"] == 1.0


def test_state_accumulates_across_batches():
    booster = load_model(MODEL_PATH)
    store = FeatureStore()
    batch1 = [{"event_id": "a", "customer_id": "c1", "event_type": "purchase", "amount": 10.0, "channel": "web", "ts": 1_700_000_000.0}]
    batch2 = [{"event_id": "b", "customer_id": "c1", "event_type": "purchase", "amount": 20.0, "channel": "web", "ts": 1_700_000_100.0}]
    score_event_rows(batch1, store, booster)
    payloads = score_event_rows(batch2, store, booster)
    assert len(payloads) == 1
    assert payloads[0]["features"]["purchase_count_30d"] == 2.0
    assert payloads[0]["features"]["total_spend_30d"] == 30.0


def test_empty_batch_produces_no_scores():
    booster = load_model(MODEL_PATH)
    store = FeatureStore()
    assert score_event_rows([], store, booster) == []
