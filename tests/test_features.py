"""Tests for rolling feature computation (hand-computed expectations)."""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from streaming_churn.features import FeatureState, FeatureStore

DAY = 86400.0
T0 = 1_700_000_000.0


def test_purchase_updates_recency_and_spend():
    s = FeatureState()
    s.update("purchase", 50.0, T0)
    s.update("purchase", 30.0, T0 + 10 * DAY)
    v = s.to_vector(T0 + 10 * DAY)
    # [recency, count_30d, spend_30d, aov, views_7d, abandon, support, cancels, days_since_event]
    assert v[0] == 0.0          # bought today
    assert v[1] == 2.0
    assert v[2] == 80.0
    assert v[3] == 40.0
    assert v[8] == 0.0


def test_30d_window_prunes_old_purchases():
    s = FeatureState()
    s.update("purchase", 100.0, T0)
    s.update("purchase", 20.0, T0 + 31 * DAY)
    v = s.to_vector(T0 + 31 * DAY)
    assert v[1] == 1.0          # only the recent purchase counts
    assert v[2] == 20.0
    assert v[0] == 0.0


def test_recency_caps_at_90_days():
    s = FeatureState()
    s.update("purchase", 10.0, T0)
    v = s.to_vector(T0 + 200 * DAY)
    assert v[0] == 90.0
    assert v[1] == 0.0          # pruned out of the 30d window


def test_views_and_carts_7d_window():
    s = FeatureState()
    for i in range(5):
        s.update("view", 0.0, T0 + i * DAY)
    s.update("add_to_cart", 0.0, T0 + 6 * DAY)
    s.update("add_to_cart", 0.0, T0 + 6 * DAY)
    s.update("purchase", 40.0, T0 + 6 * DAY)
    v = s.to_vector(T0 + 6 * DAY)
    assert v[4] == 5.0
    # 2 carts, 1 purchase in window -> abandon = (2-1)/2
    assert abs(v[5] - 0.5) < 1e-9


def test_out_of_order_events_ignored():
    s = FeatureState()
    s.update("purchase", 50.0, T0 + 5 * DAY)
    s.update("purchase", 999.0, T0)  # older than last seen -> ignored
    v = s.to_vector(T0 + 5 * DAY)
    assert v[1] == 1.0
    assert v[2] == 50.0


def test_support_and_cancel_counts():
    s = FeatureState()
    s.update("support_contact", 0.0, T0)
    s.update("support_contact", 0.0, T0 + DAY)
    s.update("cancel", 0.0, T0 + 2 * DAY)
    v = s.to_vector(T0 + 2 * DAY)
    assert v[6] == 2.0
    assert v[7] == 1.0


def test_store_tracks_customers_independently():
    store = FeatureStore()
    store.update("alice", "purchase", 10.0, T0)
    store.update("bob", "purchase", 20.0, T0)
    store.update("bob", "purchase", 30.0, T0)
    assert store.vector("alice", T0)[1] == 1.0
    assert store.vector("bob", T0)[1] == 2.0
    assert store.vector("nobody", T0) is None
    assert store.n_customers == 2
