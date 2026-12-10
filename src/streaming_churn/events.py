"""Synthetic event generator.

Generates Walmart+-style transaction / clickstream events for a
portfolio demo. All data is synthetic — no real customers, no real
transactions. The generator is seeded so runs are reproducible.
"""

from __future__ import annotations

import json
import random
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

EVENT_TYPES = ("purchase", "view", "add_to_cart", "cancel", "support_contact")
CHANNELS = ("app", "web", "store")


@dataclass
class Event:
    event_id: str
    customer_id: str
    event_type: str
    amount: float  # USD; 0.0 for non-purchase events
    channel: str
    ts: float  # epoch seconds (event time)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, raw: str) -> "Event":
        return cls(**json.loads(raw))


class EventGenerator:
    """Seeded synthetic event stream.

    A small share of customers are "at-risk" (low engagement, long gaps
    between purchases) so the churn model has signal to find. Every
    customer has a stable behaviour profile derived from its id, so the
    stream is reproducible for a given seed.
    """

    def __init__(self, n_customers: int = 500, seed: int = 42,
                 at_risk_fraction: float = 0.25):
        self.rng = random.Random(seed)
        self.n_customers = n_customers
        self.customers = [f"cust_{i:05d}" for i in range(n_customers)]
        self.at_risk = set(self.rng.sample(
            self.customers, int(n_customers * at_risk_fraction)))

    def _profile(self, customer_id: str) -> dict:
        """Per-customer behaviour knobs (deterministic per id).

        Uses a stable md5 hash, not Python's salted builtin hash, so the
        same customer id always gets the same profile in every process.
        """
        import hashlib
        h = int(hashlib.md5(customer_id.encode()).hexdigest()[:8], 16) % 10_000 / 10_000
        risky = customer_id in self.at_risk
        return {
            "purchase_p": 0.06 if risky else 0.22,
            "cancel_p": 0.05 if risky else 0.01,
            "support_p": 0.06 if risky else 0.015,
            "amount_mean": 28.0 if risky else 52.0,
            "base": h,
        }

    def next_event(self, ts: float | None = None) -> Event:
        customer_id = self.rng.choice(self.customers)
        prof = self._profile(customer_id)
        r = self.rng.random()
        if r < prof["purchase_p"]:
            event_type, amount = "purchase", round(
                self.rng.expovariate(1 / prof["amount_mean"]), 2)
        elif r < prof["purchase_p"] + prof["cancel_p"]:
            event_type, amount = "cancel", 0.0
        elif r < prof["purchase_p"] + prof["cancel_p"] + prof["support_p"]:
            event_type, amount = "support_contact", 0.0
        elif r < 0.75:
            event_type, amount = "view", 0.0
        else:
            event_type, amount = "add_to_cart", 0.0
        return Event(
            event_id=str(uuid.uuid4()),
            customer_id=customer_id,
            event_type=event_type,
            amount=amount,
            channel=self.rng.choice(CHANNELS),
            ts=ts if ts is not None else time.time(),
        )

    def generate(self, n: int, start_ts: float | None = None) -> list[Event]:
        """Generate n events with increasing event-time timestamps."""
        ts = start_ts if start_ts is not None else time.time() - 30 * 86400
        events = []
        for _ in range(n):
            ts += self.rng.expovariate(1 / 3.0)  # ~3s between events
            events.append(self.next_event(ts=ts))
        return events


def event_to_dict(event: Event) -> dict:
    return asdict(event)
