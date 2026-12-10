# Demo — streaming-churn end-to-end run

Captured Dec 9, 2026 by running `python scripts/run_demo.py
--n-events 5000 --n-customers 200` in the project venv (Python 3.12,
LightGBM 4.7.0). The run uses the in-memory broker stand-in
(`src/streaming_churn/broker.py`) because the build environment has no
Docker/Kafka — the producer, worker, and API code is the same code that
runs against real Kafka; only the transport differs.

## Transcript (verbatim)

```
streaming-churn demo — 5000 synthetic events, 200 customers, seed 42
transport: in-memory broker stand-in (no Kafka in this environment)

[producer] produced 5000 events in 0.10s (51,202 events/sec)
[worker]   scored 5000 events in 1.64s (3,050 events/sec), features tracked for 200 customers
[api]      /health -> {'status': 'ok'}
[api]      5000 scores in topic; 200 customers tracked
[api]      top 5 highest churn risk:
             cust_00129  p=0.378  band=high  recency=90d  purchases_30d=0
             cust_00070  p=0.367  band=high  recency=90d  purchases_30d=0
             cust_00154  p=0.357  band=high  recency=90d  purchases_30d=0
             cust_00086  p=0.352  band=high  recency=90d  purchases_30d=0
             cust_00114  p=0.352  band=high  recency=90d  purchases_30d=0
[api]      GET /scores/cust_00129 -> p=0.378 (high)
[api]      GET /scores/unknown-customer -> 404

demo complete — see README.md for the docker-compose / Kubernetes run.
```

## What the numbers mean (and don't mean)

- **~3,000–4,000 events/sec** is the Python worker's single-process
  scoring throughput on the build VM (feature update + LightGBM predict
  per event; 3,050 in the captured run, 3,600–4,000 in repeat runs).
  It is a real measurement, but it involved no Kafka network hop —
  treat it as a laptop number, not a benchmark.
- **~51,000 events/sec** is just the in-memory generator's production
  speed, not a system throughput claim.
- **Top-risk customers score ~0.35–0.38, not 0.9.** The model is
  calibrated and the base churn rate is ~13%, so 0.38 means roughly 3x
  base rate. Risk bands are set accordingly (high ≥ 0.30, medium ≥
  0.15) — see `model.risk_band`. The top customers are the ones with
  no purchase in 30 days (recency capped at 90d), which is exactly the
  signal the model was trained on.
- **Model quality (training run):** 20,000 synthetic customers, 13.3%
  churn rate, validation AUC **0.80** (best iteration 39). Top features
  by gain: purchase count (30d), total spend (30d), cancels (30d),
  support contacts (30d). Synthetic data, seeded and reproducible
  (`scripts/train_model.py --seed 42`).

## Reproduce it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/train_model.py
python -m pytest tests/ -q
python scripts/run_demo.py --n-events 5000 --n-customers 200
```
