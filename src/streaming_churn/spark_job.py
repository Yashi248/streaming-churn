"""PySpark Structured Streaming job: the production-intended streaming path.

Reads the `events` Kafka topic, computes the same rolling engagement
features as streaming_worker.py (recency, frequency, spend velocity,
support/cancel signals) with watermarked windowed aggregations, scores
each customer's churn risk with the pre-trained LightGBM model inside
``foreachBatch``, and writes scores to the `churn-scores` Kafka topic.

NOTE: execution status (Dec 2026): this job is written, syntax-checked
(``python -m py_compile``) and kept in sync with the Python worker's
feature definitions, but it was NOT executed end-to-end in the build
environment, which has no Java, no Spark, and no Docker. The runnable
path in this repo is streaming_worker.py (plain Python + kafka-python),
which implements identical feature/scoring logic and is covered by tests
and a real demo run. Run this job where Spark is available:

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \\
        --master k8s://https://<cluster> \\
        --conf spark.kubernetes.container.image=<image> \\
        src/streaming_churn/spark_job.py \\
        --bootstrap-servers kafka:9092 --model-path /models/churn_model.txt

Checkpoints: --checkpoint-location (exactly-once via Kafka offsets +
idempotent foreachBatch writes is the intended semantic; the sink is
at-least-once unless the downstream store dedupes on (customer_id,
scored_at)).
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

from streaming_churn.model import FEATURES, risk_band  # noqa: E402  (same feature order)

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("channel", T.StringType()),
    T.StructField("ts", T.DoubleType()),
])


def build_features(events_df):
    """Windowed rolling features per customer (30d / 7d windows).

    Mirrors features.FeatureState exactly: recency, purchase count and
    spend over 30 days, views / carts over 7 days, support and cancels
    over 30 days. A 10-minute watermark bounds late data.
    """
    df = events_df.withColumn(
        "event_ts", F.from_unixtime(F.col("ts")).cast(T.TimestampType()))
    df = df.withWatermark("event_ts", "10 minutes")
    purchases = df.filter(F.col("event_type") == "purchase")
    feats = (
        df.groupBy(F.window("event_ts", "30 days", "1 hour"), "customer_id")
        .agg(
            F.count_if(F.col("event_type") == "purchase").alias("purchase_count_30d"),
            F.coalesce(F.sum(F.when(F.col("event_type") == "purchase", F.col("amount"))), F.lit(0.0)).alias("total_spend_30d"),
            F.count_if(F.col("event_type") == "support_contact").alias("support_contacts_30d"),
            F.count_if(F.col("event_type") == "cancel").alias("cancels_30d"),
            F.max(F.when(F.col("event_type") == "purchase", F.col("event_ts"))
                  ).alias("last_purchase_ts"),
            F.max("event_ts").alias("last_event_ts"),
        )
    )
    views = (
        df.filter(F.col("event_type") == "view")
        .groupBy(F.window("event_ts", "7 days", "1 hour"), "customer_id")
        .agg(F.count("*").alias("view_count_7d"))
    )
    carts = (
        df.filter(F.col("event_type") == "add_to_cart")
        .groupBy(F.window("event_ts", "7 days", "1 hour"), "customer_id")
        .agg(F.count("*").alias("cart_count_7d"))
    )
    joined = feats.join(views, ["window", "customer_id"], "left").fillna(0, ["view_count_7d"])
    joined = joined.join(carts, ["window", "customer_id"], "left").fillna(0, ["cart_count_7d"])
    now = F.current_timestamp()
    joined = joined.withColumn(
        "recency_days",
        F.least(F.lit(90.0),
                F.greatest(F.lit(0.0), F.unix_timestamp(now) - F.unix_timestamp("last_purchase_ts")) / 86400.0))
    joined = joined.withColumn(
        "avg_order_value",
        F.when(F.col("purchase_count_30d") > 0,
               F.col("total_spend_30d") / F.col("purchase_count_30d")).otherwise(0.0))
    joined = joined.withColumn(
        "cart_abandon_rate",
        F.when(F.col("cart_count_7d") > 0,
               F.least(F.lit(1.0), F.greatest(
                   F.lit(0.0), (F.col("cart_count_7d") - F.col("purchase_count_30d")) / F.col("cart_count_7d")))).otherwise(0.0))
    joined = joined.withColumn(
        "days_since_last_event",
        F.least(F.lit(90.0),
                F.greatest(F.lit(0.0), F.unix_timestamp(now) - F.unix_timestamp("last_event_ts")) / 86400.0))
    return joined.select(
        "customer_id",
        F.col("recency_days").alias("recency_days"),
        F.col("purchase_count_30d").cast("double"),
        F.col("total_spend_30d").cast("double"),
        F.col("avg_order_value").alias("avg_order_value"),
        F.col("view_count_7d").cast("double"),
        F.col("cart_abandon_rate").alias("cart_abandon_rate"),
        F.col("support_contacts_30d").cast("double"),
        F.col("cancels_30d").cast("double"),
        F.col("days_since_last_event").alias("days_since_last_event"),
    )


def score_batch(model_path: str):
    """foreachBatch function: score one micro-batch with LightGBM."""
    # Use the shared loader, not lgb.Booster(model_file=...): it
    # normalizes CRLF line endings, which LightGBM's parser cannot
    # handle (a Windows checkout turns the model file CRLF and the
    # Spark job dies with "Model format error, expect a tree here").
    from streaming_churn.model import load_model

    booster = load_model(model_path)

    def _score(df, batch_id: int):
        pdf = df.toPandas()
        if pdf.empty:
            return
        X = pdf[FEATURES].to_numpy(dtype=float)
        pdf["churn_probability"] = booster.predict(X)
        # Same bands as model.risk_band (high >= 0.30): the calibrated
        # model's top scores are ~0.38, so 0.7/0.4 cut points would
        # mislabel the riskiest customers as "low".
        pdf["risk_band"] = pdf["churn_probability"].apply(risk_band)
        pdf["value"] = pdf.apply(
            lambda r: json.dumps({
                "customer_id": r["customer_id"],
                "churn_probability": round(float(r["churn_probability"]), 4),
                "risk_band": r["risk_band"],
            }), axis=1)
        out = pdf[["customer_id", "value"]].rename(
            columns={"customer_id": "key"})
        spark = df.sparkSession
        spark.createDataFrame(out).write.format("kafka") \
            .option("kafka.bootstrap.servers", score_batch.bootstrap_servers) \
            .option("topic", "churn-scores").save()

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
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")
    ).select("e.*")
    features = build_features(events)
    scorer = score_batch(args.model_path)
    scorer.bootstrap_servers = args.bootstrap_servers  # type: ignore
    query = (features.writeStream
             .foreachBatch(scorer)
             .outputMode("update")
             .option("checkpointLocation", args.checkpoint_location)
             .trigger(processingTime=args.trigger)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
