"""Train the LightGBM churn model on synthetic customers.

Simulates 20,000 customers with 30 days of history each, using the same
behaviour profiles as the event generator (at-risk customers buy rarely,
contact support more, cancel more). The label is "churned within the
next 30 days". Features are computed with the same rolling definitions
as features.FeatureState so training and serving agree.

Usage:  python scripts/train_model.py [--n-customers 20000] [--seed 42]
Output: models/churn_model.txt (+ models/feature_schema.json)
"""

from __future__ import annotations

import argparse
import os
import sys

import lightgbm as lgb
import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from streaming_churn.events import EventGenerator  # noqa: E402
from streaming_churn.features import FeatureStore  # noqa: E402
from streaming_churn.model import FEATURES, save_feature_schema  # noqa: E402

MODELS_DIR = os.path.join(os.path.dirname(__file__), "..", "models")


def build_training_rows(n_customers: int, seed: int):
    """One feature vector + label per synthetic customer.

    Each customer is simulated for 60 days. Purchase behaviour is
    deliberately sparse (a few purchases a month, as in real grocery /
    membership retail), so a 30-day recency window actually separates
    at-risk customers from healthy ones. Features are taken at end of
    day 30; the label is "no purchase in days 30-60". The label emerges
    from the same behaviour process — it is not injected.
    """
    gen = EventGenerator(n_customers=n_customers, seed=seed)
    rng = np.random.RandomState(seed + 1)
    start = 1_700_000_000.0  # fixed epoch start for reproducibility
    rows, labels = [], []
    for cid in gen.customers:
        prof = gen._profile(cid)
        store = FeatureStore()
        # Purchases per day: at-risk ~0.03/day (~1/month), healthy ~0.11/day.
        lam_p = prof["purchase_p"] * 0.5
        churned = True
        feat_day30 = None
        for day in range(60):
            day_start = start + day * 86400
            ts = day_start
            for _ in range(rng.poisson(lam_p)):
                ts += rng.exponential(3600)
                amount = round(rng.exponential(prof["amount_mean"]), 2)
                store.update(cid, "purchase", amount, ts)
                if day >= 30:
                    churned = False
            for _ in range(rng.poisson(2)):
                ts += rng.exponential(3600)
                store.update(cid, "view", 0.0, ts)
            for _ in range(rng.poisson(0.4)):
                ts += rng.exponential(3600)
                store.update(cid, "add_to_cart", 0.0, ts)
            if rng.random() < prof["support_p"]:
                ts += rng.exponential(3600)
                store.update(cid, "support_contact", 0.0, ts)
            if rng.random() < prof["cancel_p"]:
                ts += rng.exponential(3600)
                store.update(cid, "cancel", 0.0, ts)
            if day == 29:
                feat_day30 = store.vector(cid, day_start + 86399)
        rows.append(feat_day30)
        labels.append(1 if churned else 0)
    return np.asarray(rows, dtype=float), np.asarray(labels, dtype=int)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--n-customers", type=int, default=20000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    X, y = build_training_rows(args.n_customers, args.seed)
    print(f"training rows: {X.shape}, churn rate: {y.mean():.3f}")
    split = int(0.8 * len(X))
    train = lgb.Dataset(X[:split], label=y[:split], feature_name=FEATURES)
    valid = lgb.Dataset(X[split:], label=y[split:], feature_name=FEATURES)
    params = {
        "objective": "binary",
        "metric": "auc",
        "verbosity": -1,
        "seed": args.seed,
        "num_leaves": 31,
        "learning_rate": 0.05,
        "feature_fraction": 0.9,
        "bagging_fraction": 0.9,
        "bagging_freq": 1,
    }
    booster = lgb.train(params, train, num_boost_round=200,
                        valid_sets=[valid],
                        callbacks=[lgb.early_stopping(20, verbose=False)])
    auc = booster.best_score["valid_0"]["auc"]
    print(f"validation AUC: {auc:.4f} (best iteration {booster.best_iteration})")
    print("feature importance (gain):")
    for name, imp in sorted(zip(FEATURES, booster.feature_importance("gain")),
                            key=lambda t: -t[1]):
        print(f"  {name}: {imp:.0f}")

    os.makedirs(MODELS_DIR, exist_ok=True)
    out = os.path.join(MODELS_DIR, "churn_model.txt")
    booster.save_model(out)
    save_feature_schema(os.path.join(MODELS_DIR, "feature_schema.json"))
    print(f"saved model to {out}")


if __name__ == "__main__":
    main()
