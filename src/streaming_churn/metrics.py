"""Prometheus metrics shared by the streaming worker and the API."""

from prometheus_client import Counter, Histogram

EVENTS_CONSUMED = Counter(
    "churn_events_consumed_total",
    "Events consumed from the events topic", ["event_type"])
SCORES_PRODUCED = Counter(
    "churn_scores_produced_total",
    "Churn scores produced to the scores topic")
SCORING_LATENCY = Histogram(
    "churn_scoring_latency_seconds",
    "Time to compute features and score one event",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0))
SCORING_ERRORS = Counter(
    "churn_scoring_errors_total",
    "Events that failed feature computation or scoring")
API_SCORE_REQUESTS = Counter(
    "churn_api_score_requests_total",
    "API requests for churn scores", ["status"])
