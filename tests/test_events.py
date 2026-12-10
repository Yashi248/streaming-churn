"""Tests for the event generator (seeded, reproducible, sane mix)."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from streaming_churn.events import Event, EventGenerator


def test_generator_is_reproducible():
    g1 = EventGenerator(n_customers=100, seed=7)
    g2 = EventGenerator(n_customers=100, seed=7)
    e1 = [g1.next_event(ts=1_700_000_000.0 + i) for i in range(50)]
    e2 = [g2.next_event(ts=1_700_000_000.0 + i) for i in range(50)]
    assert [(e.event_type, e.customer_id, e.amount) for e in e1] == \
           [(e.event_type, e.customer_id, e.amount) for e in e2]


def test_events_round_trip_json():
    event = Event(event_id="x", customer_id="cust_00001", event_type="purchase",
                  amount=42.5, channel="app", ts=1_700_000_000.0)
    assert Event.from_json(event.to_json()) == event


def test_at_risk_customers_purchase_less():
    gen = EventGenerator(n_customers=200, seed=3)
    events = gen.generate(20000)
    by_risk = {"risk": [0, 0], "safe": [0, 0]}  # [purchases, total]
    for e in events:
        bucket = "risk" if e.customer_id in gen.at_risk else "safe"
        by_risk[bucket][1] += 1
        if e.event_type == "purchase":
            by_risk[bucket][0] += 1
    risk_rate = by_risk["risk"][0] / by_risk["risk"][1]
    safe_rate = by_risk["safe"][0] / by_risk["safe"][1]
    assert risk_rate < safe_rate, (risk_rate, safe_rate)
