"""Tests for the LightGBM scoring path (uses the trained model artifact)."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from streaming_churn.model import FEATURES, load_model, make_score_payload, risk_band, score

MODEL_PATH = os.path.join(os.path.dirname(__file__), "..", "models", "churn_model.txt")


def test_model_loads_and_has_expected_features():
    booster = load_model(MODEL_PATH)
    assert booster.num_feature() == len(FEATURES)
    assert list(booster.feature_name()) == FEATURES


def test_model_loads_with_crlf_line_endings(tmp_path):
    # Regression test (Dec 9, 2026 laptop run): a Windows checkout
    # turns the model file CRLF and LightGBM's parser aborts with
    # "Model format error, expect a tree here." The loader must
    # normalize line endings so the load works either way.
    raw = open(MODEL_PATH, "rb").read().replace(b"\n", b"\r\n")
    crlf_path = tmp_path / "churn_model_crlf.txt"
    crlf_path.write_bytes(raw)
    booster = load_model(str(crlf_path))
    assert booster.num_trees() == 39
    assert list(booster.feature_name()) == FEATURES


def test_at_risk_profile_scores_higher_than_healthy():
    booster = load_model(MODEL_PATH)
    # [recency, purchases_30d, spend_30d, aov, views_7d, abandon, support, cancels, days_since_event]
    at_risk = [45.0, 0.0, 0.0, 0.0, 1.0, 0.8, 3.0, 2.0, 45.0]
    healthy = [2.0, 6.0, 320.0, 53.0, 12.0, 0.1, 0.0, 0.0, 1.0]
    p_risk = score(booster, at_risk)
    p_healthy = score(booster, healthy)
    assert 0.0 <= p_healthy < p_risk <= 1.0
    # The model is calibrated, not overconfident: base churn rate is ~13%,
    # so a risky profile scores ~0.4, not 0.9. What matters is separation.
    assert p_risk > 0.35, f"at-risk profile should score clearly higher, got {p_risk}"
    assert p_healthy < 0.15, f"healthy profile should score low, got {p_healthy}"
    assert p_risk > 3 * p_healthy


def test_risk_bands():
    # Bands are calibrated to the model's output range (see model.risk_band):
    # 0.30 is ~2.5x the ~13% base churn rate, so it is "high".
    assert risk_band(0.9) == "high"
    assert risk_band(0.30) == "high"
    assert risk_band(0.2) == "medium"
    assert risk_band(0.15) == "medium"
    assert risk_band(0.1) == "low"


def test_score_payload_shape():
    payload = make_score_payload("cust_00001", 0.83, [45.0, 0, 0, 0, 1, 0.8, 3, 2, 45], 1_700_000_000.0)
    assert payload["customer_id"] == "cust_00001"
    assert payload["churn_probability"] == 0.83
    assert payload["risk_band"] == "high"
    assert set(payload["features"]) == set(FEATURES)
    assert payload["scored_at"] == 1_700_000_000.0
