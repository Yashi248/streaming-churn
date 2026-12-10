"""Rolling per-customer engagement features.

The streaming job maintains one FeatureState per customer and updates it
as events arrive. Features mirror the batch feature table from the
MathCo/Walmart+ work (recency, frequency, spend velocity) but are
computed incrementally on the event stream instead of in a daily batch.

Feature vector (in model order — see model.FEATURES):
    recency_days          days since last purchase (capped at 90)
    purchase_count_30d    purchases in the last 30 days
    total_spend_30d       dollars spent in the last 30 days
    avg_order_value       total_spend_30d / purchase_count_30d (0 if none)
    view_count_7d         views in the last 7 days
    cart_abandon_rate     (add_to_cart - purchase) / add_to_cart, 7d (0 if none)
    support_contacts_30d  support contacts in the last 30 days
    cancels_30d           cancellations in the last 30 days
    days_since_last_event days since any event (capped at 90)
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

SECONDS_PER_DAY = 86400.0
WINDOW_30D = 30 * SECONDS_PER_DAY
WINDOW_7D = 7 * SECONDS_PER_DAY
CAP_DAYS = 90.0


@dataclass
class FeatureState:
    """Incremental rolling features for one customer."""

    last_purchase_ts: float | None = None
    last_event_ts: float | None = None
    # (ts, amount) for purchases, (ts,) for other event types
    purchases: deque = field(default_factory=deque)  # (ts, amount)
    views_7d: deque = field(default_factory=deque)  # ts
    carts_7d: deque = field(default_factory=deque)  # ts
    support_30d: deque = field(default_factory=deque)  # ts
    cancels_30d: deque = field(default_factory=deque)  # ts

    def _prune(self, now: float) -> None:
        while self.purchases and self.purchases[0][0] < now - WINDOW_30D:
            self.purchases.popleft()
        while self.views_7d and self.views_7d[0] < now - WINDOW_7D:
            self.views_7d.popleft()
        while self.carts_7d and self.carts_7d[0] < now - WINDOW_7D:
            self.carts_7d.popleft()
        while self.support_30d and self.support_30d[0] < now - WINDOW_30D:
            self.support_30d.popleft()
        while self.cancels_30d and self.cancels_30d[0] < now - WINDOW_30D:
            self.cancels_30d.popleft()

    def update(self, event_type: str, amount: float, ts: float) -> None:
        """Apply one event. Out-of-order events (ts older than the last
        seen event for this customer) are ignored — event time only moves
        forward per customer, which keeps the rolling windows correct."""
        if self.last_event_ts is not None and ts < self.last_event_ts:
            return
        self.last_event_ts = ts
        if event_type == "purchase":
            self.purchases.append((ts, amount))
            self.last_purchase_ts = ts
        elif event_type == "view":
            self.views_7d.append(ts)
        elif event_type == "add_to_cart":
            self.carts_7d.append(ts)
        elif event_type == "support_contact":
            self.support_30d.append(ts)
        elif event_type == "cancel":
            self.cancels_30d.append(ts)
        self._prune(ts)

    def to_vector(self, now: float) -> list[float]:
        self._prune(now)
        recency = CAP_DAYS if self.last_purchase_ts is None else min(
            (now - self.last_purchase_ts) / SECONDS_PER_DAY, CAP_DAYS)
        n_purchases = len(self.purchases)
        total_spend = sum(a for _, a in self.purchases)
        avg_order = total_spend / n_purchases if n_purchases else 0.0
        n_carts = len(self.carts_7d)
        abandon = ((n_carts - n_purchases) / n_carts) if n_carts else 0.0
        days_since_event = CAP_DAYS if self.last_event_ts is None else min(
            (now - self.last_event_ts) / SECONDS_PER_DAY, CAP_DAYS)
        return [
            recency,
            float(n_purchases),
            total_spend,
            avg_order,
            float(len(self.views_7d)),
            max(0.0, min(1.0, abandon)),
            float(len(self.support_30d)),
            float(len(self.cancels_30d)),
            days_since_event,
        ]


class FeatureStore:
    """Per-customer feature state for the streaming job."""

    def __init__(self) -> None:
        self._states: dict[str, FeatureState] = {}

    def update(self, customer_id: str, event_type: str, amount: float,
               ts: float) -> list[float]:
        state = self._states.setdefault(customer_id, FeatureState())
        state.update(event_type, amount, ts)
        return state.to_vector(ts)

    def vector(self, customer_id: str, now: float) -> list[float] | None:
        state = self._states.get(customer_id)
        return state.to_vector(now) if state is not None else None

    @property
    def n_customers(self) -> int:
        return len(self._states)
