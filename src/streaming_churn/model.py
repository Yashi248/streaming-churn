"""LightGBM churn model: train on synthetic data, load, score.

The model is trained on synthetic customers whose behaviour profiles
match the event generator (see events.EventGenerator): at-risk customers
purchase rarely, contact support more, and cancel more. The label is
"churned within 30 days", again synthetic, generated with the same
seeded process. This is a portfolio model, not a production model.
"""

from __future__ import annotations

import json
import os

import lightgbm as lgb
import numpy as np

FEATURES = [
    "recency_days",
    "purchase_count_30d",
    "total_spend_30d",
    "avg_order_value",
    "view_count_7d",
    "cart_abandon_rate",
    "support_contacts_30d",
    "cancels_30d",
    "days_since_last_event",
]

MODEL_PATH = os.path.join(os.path.dirname(__file__), "..", "..",
                          "models", "churn_model.txt")


def load_model(path: str = MODEL_PATH) -> lgb.Booster:
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"Model file not found: {path}. Run scripts/train_model.py first.")
    # LightGBM's C++ model parser cannot parse CRLF line endings: it
    # loses sync and aborts with "Model format error, expect a tree
    # here." A Windows checkout (git autocrlf) turns this file CRLF,
    # which crashed the Spark job on the laptop run (Dec 9, 2026) with
    # exactly that error. Normalize here so the load works whatever
    # the checkout did; .gitattributes also forces LF for *.txt, so
    # this is the belt under the braces.
    with open(path, "rb") as f:
        text = f.read().decode("utf-8")
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    return lgb.Booster(model_str=text)


def score(booster: lgb.Booster, vector: list[float]) -> float:
    """Churn probability in [0, 1] for one feature vector."""
    arr = np.asarray([vector], dtype=np.float64)
    return float(booster.predict(arr)[0])


def risk_band(probability: float) -> str:
    """Risk band, calibrated to this model's output range.

    The model is calibrated and the base churn rate is ~13%, so a
    predicted probability of 0.30 already means ~2.5x base rate, that
    is "high" for this population. Thresholds of 0.7/0.4 would make the
    top band nearly unreachable and mislabel the riskiest customers.
    """
    if probability >= 0.30:
        return "high"
    if probability >= 0.15:
        return "medium"
    return "low"


def make_score_payload(customer_id: str, probability: float,
                       features: list[float], ts: float) -> dict:
    return {
        "customer_id": customer_id,
        "churn_probability": round(probability, 4),
        "risk_band": risk_band(probability),
        "features": dict(zip(FEATURES, [round(f, 3) for f in features])),
        "scored_at": ts,
    }


def save_feature_schema(path: str) -> None:
    with open(path, "w") as f:
        json.dump({"features": FEATURES}, f, indent=2)
