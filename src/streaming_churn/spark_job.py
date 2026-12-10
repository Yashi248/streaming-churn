"""PySpark Structured Streaming job: the production-intended streaming path.

Reads the `events` Kafka topic, maintains the same per-customer rolling
engagement features as streaming_worker.py (FeatureStore: recency, 30d
purchases / spend / support / cancels, 7d views / carts), scores each
customer with the pre-trained LightGBM model inside ``foreachBatch``,
and writes scores to the `churn-scores` Kafka topic.

Design note (Dec 2026): an earlier version computed the features with
Spark SQL windowed aggregations (a 30-day window for purchases, 7-day
windows for views/carts) joined together. That query cannot start:
Spark does not support a join between two streaming DataFrames in
Update output mode (``AnalysisException`` at ``query.start()``), and
Append mode would only emit a window once the watermark passes its
end, 30 days after the events, so no score would ever appear in a
verify run. The features are therefore computed in Python on the
driver, in ``foreachBatch``, using the same ``FeatureStore`` the
plain-Python worker uses, so the Spark path and the worker path produce
identical feature vectors from the same events. Spark still owns the
streaming machinery: the Kafka source, micro-batching, offset
checkpointing, and the Kafka sink.

Honest limitation: per-customer feature state lives in a driver-side
dict, exactly like the Python worker's in-memory state (which is why
that worker runs at replicas: 1). If the driver restarts, offsets
resume from the checkpoint but the feature state rebuilds from
post-restart events only. The production pattern for this state is
``mapGroupsWithState`` with Spark's state store; that is the documented
next step, not something this job pretends to do.

Run this job where Spark is available:

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
        --master spark://spark-master:7077 \\
        src/streaming_churn/spark_job.py \\
        --bootstrap-servers kafka:9092 --model-path /models/churn_model.txt

Checkpoints: --checkpoint-location (offsets are checkpointed, so a
restart resumes from the last committed offset; feature state is not
checkpointed, see the limitation above).
"""

from __future__ import annotations

import argparse
import json

# Imported lazily so `python -m py_compile` and local tooling work without
# a Spark installation; spark-submit provides pyspark at runtime.
try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
except ImportError:  # pragma: no cover - runtime only
    SparkSession = None  # type: ignore
    F = None  # type: ignore
    T = None  # type: ignore

from streaming_churn.features import FeatureStore  # noqa: E402
from streaming_churn.model import make_score_payload, score  # noqa: E402


def score_event_rows(rows, store: FeatureStore, booster):
    """Apply event dicts to the FeatureStore and score affected customers.

    Pure function (no Spark), so it is unit-testable: ``rows`` is an
    iterable of dicts with ``customer_id``, ``event_type``, ``amount``
    and ``ts`` (epoch seconds), as produced by the batch DataFrame's
    ``to_dict("records")``. Returns one score payload per affected
    customer (see model.make_score_payload), with features computed
    after all of the batch's events are applied, so the score reflects
    the whole batch. Rows with a missing customer or timestamp are
    skipped; the store is mutated (it is the driver's per-customer
    state, shared across batches).
    """
    affected: dict[str, float] = {}
    for row in sorted(rows, key=lambda r: r.get("ts") or 0.0):
        customer_id = row.get("customer_id")
        ts = row.get("ts")
        if customer_id is None or ts is None:
            continue
        ts = float(ts)
        amount = row.get("amount")
        store.update(customer_id, row.get("event_type", ""),
                     float(amount) if amount is not None else 0.0, ts)
        affected[customer_id] = max(affected.get(customer_id, 0.0), ts)
    payloads = []
    for customer_id, ts in affected.items():
        vector = store.vector(customer_id, ts)
        if vector is None:
            continue
        payloads.append(
            make_score_payload(customer_id, score(booster, vector), vector, ts))
    return payloads


def score_batch(model_path: str, bootstrap_servers: str,
                out_topic: str = "churn-scores"):
    """foreachBatch function: score one micro-batch with LightGBM.

    The model and the per-customer feature state are created once, on
    the driver, and shared across batches. The model is loaded through
    the shared loader, not ``lgb.Booster(model_file=...)``: it
    normalizes CRLF line endings, which LightGBM's parser cannot
    handle (a Windows checkout turns the model file CRLF and the Spark
    job dies with "Model format error, expect a tree here").
    """
    from streaming_churn.model import load_model

    booster = load_model(model_path)
    store = FeatureStore()

    def _score(df, batch_id: int):
        pdf = df.toPandas()
        if pdf.empty:
            return
        payloads = score_event_rows(pdf.to_dict("records"), store, booster)
        if not payloads:
            return
        out = [{"key": p["customer_id"], "value": json.dumps(p)}
               for p in payloads]
        spark = df.sparkSession
        spark.createDataFrame(out).write.format("kafka") \
            .option("kafka.bootstrap.servers", bootstrap_servers) \
            .option("topic", out_topic).save()

    return _score


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--in-topic", default="events")
    parser.add_argument("--out-topic", default="churn-scores")
    parser.add_argument("--model-path", default="/models/churn_model.txt")
    parser.add_argument("--checkpoint-location", default="/tmp/checkpoints/churn")
    parser.add_argument("--trigger", default="5 seconds")
    args = parser.parse_args()

    event_schema = T.StructType([
        T.StructField("event_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("channel", T.StringType()),
        T.StructField("ts", T.DoubleType()),
    ])

    spark = (SparkSession.builder
             .appName("streaming-churn-scoring")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap_servers)
           .option("subscribe", args.in_topic)
           .option("startingOffsets", "latest")
           .load())
    events = raw.select(
        F.from_json(F.col("value").cast("string"), event_schema).alias("e")
    ).select("e.*")
    scorer = score_batch(args.model_path, args.bootstrap_servers,
                         args.out_topic)
    query = (events.writeStream
             .foreachBatch(scorer)
             .outputMode("append")
             .option("checkpointLocation", args.checkpoint_location)
             .trigger(processingTime=args.trigger)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
