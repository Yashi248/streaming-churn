"""Tests for the FastAPI scores service."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from fastapi.testclient import TestClient

from streaming_churn import api


def _client_with_scores():
    api.STORE._scores.clear()
    api.STORE.put({"customer_id": "cust_00001", "churn_probability": 0.82,
                   "risk_band": "high", "features": {}, "scored_at": 1.0})
    api.STORE.put({"customer_id": "cust_00002", "churn_probability": 0.12,
                   "risk_band": "low", "features": {}, "scored_at": 1.0})
    api.CONSUMER_ALIVE.set()
    return TestClient(api.app)


def test_health():
    with TestClient(api.app) as client:
        assert client.get("/health").json() == {"status": "ok"}


def test_ready_requires_consumer():
    api.CONSUMER_ALIVE.clear()
    with TestClient(api.app) as client:
        assert client.get("/ready").status_code == 503
    api.CONSUMER_ALIVE.set()


def test_get_score_hit_and_miss():
    client = _client_with_scores()
    r = client.get("/scores/cust_00001")
    assert r.status_code == 200
    assert r.json()["risk_band"] == "high"
    assert client.get("/scores/nope").status_code == 404


def test_top_risk_sorted():
    client = _client_with_scores()
    r = client.get("/scores?limit=1")
    assert r.status_code == 200
    body = r.json()
    assert body["customers_tracked"] == 2
    assert body["scores"][0]["customer_id"] == "cust_00001"


def test_metrics_endpoint():
    client = _client_with_scores()
    r = client.get("/metrics")
    assert r.status_code == 200
    assert "churn_api_score_requests_total" in r.text
