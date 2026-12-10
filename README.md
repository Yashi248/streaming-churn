# streaming-churn: real-time churn scoring on Kafka + Kubernetes

A streaming re-engineering of a batch churn pipeline: Walmart+-style
transaction and clickstream events flow through Kafka, a
streaming job computes rolling engagement features per customer and
scores churn risk live with a pre-trained LightGBM model, and a FastAPI
service serves the latest scores. It runs on Kubernetes (with a Helm
chart) or locally with docker-compose.

## Problem

At MathCo, the Walmart+ churn pipeline was batch: a dbt/Airflow/BigQuery
job refreshed a ~5M customer table once a day, a LightGBM model scored
churn on that snapshot, and the scores went stale between refreshes. A
customer who stopped buying on Monday looked fine until Tuesday's run.
The question this project answers is how the same problem works as a
streaming system: every event updates the customer's features
immediately, and the churn score is always current.

## Solution

Rebuild the same churn problem as a streaming pipeline. A producer generates seeded transaction and clickstream events
into Kafka. A streaming job maintains rolling per-customer features
(recency, 30-day purchases and spend, 7-day views and cart abandonment,
30-day support contacts and cancels) and scores each affected customer
with the same LightGBM model from the batch work. Scores land in a
second Kafka topic, and a FastAPI service serves them on demand. The
whole stack is packaged for Kubernetes with plain manifests and a Helm
chart, plus Prometheus metrics.

## Architecture

```
events                        Kafka topics              streaming job
┌──────────────┐   events   ┌────────────────┐   ┌───────────────────────┐
│  producer.py │ ────────▶  │ events (6 part)│──▶│ streaming_worker.py   │
│  (seeded gen)│            └────────────────┘   │  rolling features     │
└──────────────┘                                 │  LightGBM scoring     │
                                                 └──────────┬────────────┘
                                                            │ churn-scores
                                                 ┌──────────▼────────────┐
                                                 │ api.py (FastAPI)      │
                                                 │  GET /scores/{id}    │
                                                 │  GET /scores?limit=N │
                                                 │  GET /health /ready  │
                                                 │  GET /metrics        │
                                                 └───────────────────────┘
```

Two streaming paths implement the same feature and scoring logic:

| Path | File | Status |
|---|---|---|
| Python worker (kafka-python) | `src/streaming_churn/streaming_worker.py` | Runnable; tested; used in docker-compose and the demo |
| PySpark Structured Streaming | `src/streaming_churn/spark_job.py` | Kafka source, micro-batches, checkpoints, Kafka sink; features computed in Python on the driver with the same FeatureStore as the worker (see the design note in the file) |

## Components

| Component | File | What it does |
|---|---|---|
| Event generator | `src/streaming_churn/events.py` | Seeded events: purchase, view, add_to_cart, support_contact, cancel |
| Feature store | `src/streaming_churn/features.py` | Rolling per-customer features (see below) |
| Model | `src/streaming_churn/model.py`, `models/churn_model.txt` | LightGBM load/score, risk bands (high >= 0.30, medium >= 0.15) |
| Producer | `src/streaming_churn/producer.py` | Publishes events to the `events` topic |
| Python worker | `src/streaming_churn/streaming_worker.py` | Consumes events, updates features, scores, publishes to `churn-scores` |
| Spark job | `src/streaming_churn/spark_job.py` | Same logic as Structured Streaming with foreachBatch |
| API | `src/streaming_churn/api.py` | FastAPI service: latest score per customer, top-N by risk |
| Broker stand-in | `src/streaming_churn/broker.py` | In-memory Kafka stand-in for the demo and tests only |
| Metrics | `src/streaming_churn/metrics.py` | Prometheus counters and latency histograms |
| Training | `scripts/train_model.py` | Trains LightGBM on 20,000 customers (validation AUC 0.80) |
| Demo | `scripts/run_demo.py` | End-to-end demo with the in-memory broker |
| Deployment | `k8s/`, `helm/streaming-churn/`, `monitoring/prometheus.yml` | Plain manifests, Helm chart, Prometheus scrape config |
| Laptop run pack | `laptop/` | Full docker-compose stack (real Kafka + Spark), kind deploy, `verify.sh`; see `laptop/RUNBOOK.md` |

### Features (per customer, rolling)

Recency, purchase count and spend over 30 days, average order value,
views and cart-abandon rate over 7 days, support contacts and cancels
over 30 days, days since last event. Full definitions in
`src/streaming_churn/features.py`; schema in `models/feature_schema.json`.

## Workflows

### Data flow

1. The producer generates events and publishes them to the `events`
   topic (6 partitions).
2. The streaming job (Python worker or Spark job) consumes each event,
   updates that customer's rolling features, and scores the customer
   with LightGBM.
3. The score is published to the `churn-scores` topic as JSON
   (`customer_id`, `churn_probability`, `risk_band`, `features`,
   `scored_at`).
4. The API consumes `churn-scores`, keeps the latest score per
   customer in memory, and serves it at `GET /scores/{id}` and
   `GET /scores?limit=N`.

### Run it locally (no Kafka needed)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/train_model.py            # trains LightGBM -> models/churn_model.txt
python -m pytest tests/ -q               # 25 tests
python scripts/run_demo.py               # end-to-end demo, in-memory broker
```

See `DEMO.md` for the demo transcript.

### Run it with Kafka (docker-compose, Python worker path)

```bash
docker compose up --build
curl localhost:8000/health
curl "localhost:8000/scores?limit=5"
curl localhost:8001/metrics   # worker Prometheus metrics
curl localhost:8000/metrics   # API Prometheus metrics
# Prometheus UI: http://localhost:9090
```

### Run the real stack on a laptop (Kafka + Spark + kind)

```bash
# Path A: docker-compose with Spark (do this first)
docker compose -f laptop/docker-compose.full.yml up -d --build
bash laptop/verify.sh            # proves producer -> Kafka -> Spark -> API

# Path B: kind + Helm (Python worker path, not Spark)
bash laptop/deploy-kind.sh
MODE=kind bash laptop/verify.sh
```

Start with `laptop/RUNBOOK.md`.

### Run it on Kubernetes (kind / minikube)

```bash
# Build and load the image into the cluster
docker build -t streaming-churn:0.1.0 .
kind load docker-image streaming-churn:0.1.0   # or: minikube image load

# Plain manifests
kubectl apply -f k8s/
kubectl get pods -w
kubectl port-forward svc/churn-api 8000:80
curl "localhost:8000/scores?limit=5"

# Or Helm
helm install streaming-churn helm/streaming-churn
helm template streaming-churn helm/streaming-churn   # render only

# Spark job (needs a Spark cluster; not executed in this repo's build env)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  --master k8s://https://<cluster> \
  src/streaming_churn/spark_job.py \
  --bootstrap-servers churn-kafka:9092 \
  --model-path /models/churn_model.txt
```

## Scaling to production volumes

The project runs on 20,000 customers in training and a few thousand
events in the demo, with the single-process worker measured at
~3,000-4,000 events/sec. The same design scales to 100M transactions
and 10M members with these changes:

- **Partition by customer.** Key every event by customer_id and raise
  the `events` topic from 6 partitions to 100+. One customer's events
  always land on the same partition, so rolling features stay local
  and correct.
- **Move state out of process memory.** The driver-side feature dict
  holds thousands of customers, not 10M. At 10M members the state
  moves to Spark's state store (`mapGroupsWithState`) or a shared
  store (RocksDB/Redis), with checkpointing so a restart resumes
  without rebuilding from scratch. Rough size: ~1 KB of rolling state
  per customer puts 10M members near 10 GB, which is why it cannot
  live in one process.
- **Scale the brokers.** Single-broker KRaft becomes 3 brokers with
  replication factor 3 and more partitions; producers keep acks=all.
- **Throughput headroom.** 100M transactions a day is ~1,150 events
  per second on average, ~3,000-6,000 at peak. The single-process
  worker covers the average but not the peak with headroom; the Spark
  job scales out by adding executors, one per partition group.
- **Exactly-once at the sink.** Scores are written with
  (customer_id, scored_at) as the key so a reprocessed batch
  overwrites the same row instead of duplicating it.

## Status

Verified end to end on a laptop on Dec 10, 2026: `verify.sh` passes
7/7 on the docker-compose path (real Kafka + Spark Structured
Streaming + LightGBM + FastAPI), and a live score for
`verify-customer-001` checks out against its 5 test events. The kind
path has not been run yet. Full verification log, honest-framing notes,
design tradeoffs, and interview talking points live in
[`docs/details.md`](docs/details.md).
