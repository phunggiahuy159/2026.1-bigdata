"""Điểm vào job batch_ml. Ba bước, chạy từng bước: label -> train -> score.

    spark-submit jobs/batch_ml/job.py label --start 2026-12-11 --end 2026-12-12
    spark-submit jobs/batch_ml/job.py sb-labels --csv s3a://models/labels/sb.csv
    spark-submit jobs/batch_ml/job.py train --model-path s3a://models/domain_clf/v1
    spark-submit jobs/batch_ml/job.py campaigns            # gold.campaigns -> MongoDB campaigns
    spark-submit jobs/batch_ml/job.py score --day 2026-12-12 --model-path s3a://models/domain_clf/v1

Cấu hình qua biến môi trường: FEATURES_TABLE (silver.domain_features), LABELS_TABLE (silver.labels),
SCORES_TABLE (gold.domain_scores), MONGODB_URI (chỉ bước score; không có thì bỏ qua Mongo).
Bước train in dòng `ML_METRICS {...}` và ghi metrics.json cạnh mô hình; không ghi domain nào ra log.
"""

from __future__ import annotations

import argparse
import json
import os

# Image Spark chạy Python 3.10: không có datetime.UTC, dùng timezone.utc.
from datetime import date, datetime, timezone  # noqa: UP017

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from jobs.batch_ml.autolabel import pick_best_label, rule_labels
from jobs.batch_ml.campaigns import campaign_document, sync_campaigns
from jobs.batch_ml.ddl import ensure_tables
from jobs.batch_ml.model import evaluate, fit_cv, time_split, with_derived
from jobs.batch_ml.sblabels import sb_labels
from jobs.batch_ml.score import score_frame, write_mongo

FEATURES_TABLE = os.environ.get("FEATURES_TABLE", "silver.domain_features")
LABELS_TABLE = os.environ.get("LABELS_TABLE", "silver.labels")
SCORES_TABLE = os.environ.get("SCORES_TABLE", "gold.domain_scores")
CAMPAIGNS_TABLE = os.environ.get("CAMPAIGNS_TABLE", "gold.campaigns")
MIN_CONFIDENCE = 0.6


def now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)  # noqa: UP017


def merge_labels(spark: SparkSession, labels) -> None:
    labels.createOrReplaceTempView("new_labels")
    spark.sql(f"""
        MERGE INTO {LABELS_TABLE} t USING new_labels s
        ON t.registered_domain = s.registered_domain AND t.label_source = s.label_source
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    counts = spark.table(LABELS_TABLE).groupBy("label_source", "label").count().collect()
    print("LABELS", {(r.label_source, r.label): r["count"] for r in counts}, flush=True)


def step_label(spark: SparkSession, start: date, end: date) -> None:
    feats = spark.read.table(FEATURES_TABLE).where(F.col("feature_date").between(start, end))
    merge_labels(spark, rule_labels(feats, now_utc()))


def step_sb_labels(spark: SparkSession, csv_path: str) -> None:
    """CSV Safe Browsing -> silver.labels (label_source = safe_browsing)."""
    labels = sb_labels(spark, csv_path)
    # Nguồn CSV nhỏ (vài nghìn dòng). MERGE trực tiếp từ nguồn CSV lỗi với Iceberg ("Couldn't find
    # label_source" do cột _file của nguồn), nên đưa qua driver thành DataFrame trong bộ nhớ.
    merge_labels(spark, spark.createDataFrame(labels.collect(), labels.schema))


def training_frame(spark: SparkSession, sources: list[str] | None = None):
    """Đặc trưng join nhãn tốt nhất mỗi domain; `sources` giới hạn nguồn nhãn được dùng
    (ví dụ ["rule", "official"] cho bản chỉ có nhãn luật)."""
    table = spark.read.table(LABELS_TABLE)
    if sources:
        table = table.where(F.col("label_source").isin(sources))
    labels = pick_best_label(table).where(F.col("confidence") >= MIN_CONFIDENCE)
    labels = labels.select(
        "registered_domain",
        "label_source",
        (F.col("label") == "phishing").cast("int").alias("y"),
    )
    feats = spark.read.table(FEATURES_TABLE)
    return with_derived(feats.join(labels, "registered_domain"))


def sb_holdout(spark: SparkSession, test):
    """Phần của `test` (đã có cột dẫn xuất) có nhãn Safe Browsing: None nếu không có."""
    sb = (
        spark.read.table(LABELS_TABLE)
        .where(F.col("label_source") == "safe_browsing")
        .select(
            "registered_domain",
            (F.col("label") == "phishing").cast("int").alias("y_sb"),
        )
    )
    joined = test.join(sb, "registered_domain").withColumn("y", F.col("y_sb"))
    return joined if joined.limit(1).count() else None


def step_train(
    spark: SparkSession,
    model_path: str,
    test_dates: int,
    sources: list[str] | None = None,
    holdout_sb: bool = False,
) -> None:
    df = training_frame(spark, sources).persist(StorageLevel.MEMORY_AND_DISK)
    if holdout_sb:
        ids = test.select("registered_domain").distinct()
        train = df.join(ids, "registered_domain", "left_anti")
        test = sb_holdout(spark, with_derived(spark.read.table(FEATURES_TABLE)))
        train = df.join(
            test.select("registered_domain").distinct(), "registered_domain", "left_anti"
        )
        test_days, split_mode = [], "safe_browsing_holdout"
    else:
        train, test, test_days, split_mode = time_split(df, test_dates)
    metrics, best_model, best_key, best_pr = {}, None, None, -1.0
    for kind, feature_set in [("lr", "full"), ("gbt", "full"), ("lr", "no_rule_signals")]:
        key = f"{kind}/{feature_set}"
        model = fit_cv(train, kind, feature_set)
        metrics[key] = evaluate(model, test)
        if not holdout_sb:
            sb_test = sb_holdout(spark, test)
            if sb_test is not None:
                metrics[key]["on_safe_browsing"] = evaluate(model, sb_test)
        print("ML_METRICS", json.dumps({key: metrics[key]}), flush=True)
        pr = metrics[key]["auc_pr"] or 0.0
        if feature_set == "full" and pr > best_pr:  # chỉ giữ một mô hình trong RAM driver
            best_model, best_key, best_pr = model, key, pr
        del model
    report = {
        "best": best_key,
        "split": split_mode,
        "train_rows": train.count(),
        "test_days": [str(d) for d in test_days],
        "runs": metrics,
    }
    best_model.write().overwrite().save(model_path)
    spark.createDataFrame([(json.dumps(report),)], "value string").coalesce(1).write.mode(
        "overwrite"
    ).text(f"{model_path}/metrics")
    print("ML_REPORT", json.dumps(report), flush=True)


def step_score(spark: SparkSession, day: date, model_path: str, version: str) -> None:
    model = PipelineModel.load(model_path)
    feats = spark.read.table(FEATURES_TABLE).where(F.col("feature_date") == F.lit(day))
    scores = score_frame(model, feats, version, now_utc()).cache()
    scores.writeTo(SCORES_TABLE).overwritePartitions()
    uri = os.environ.get("MONGODB_URI")
    if uri:
        write_mongo(scores, uri)
    print("SCORED", day, scores.count(), "mongo" if uri else "no-mongo", flush=True)


def step_campaigns(spark: SparkSession, run_date: date | None) -> None:
    """gold.campaigns (run_date mới nhất hoặc --run-date) -> MongoDB campaigns."""
    from pymongo import MongoClient

    table = spark.read.table(CAMPAIGNS_TABLE)
    day = run_date or table.agg(F.max("run_date")).first()[0]
    if day is None:
        print("CAMPAIGNS none", flush=True)
        return
    rows = table.where(F.col("run_date") == F.lit(day)).select(
        "*",
        F.expr("unix_millis(first_seen_ts)").alias("first_seen_ts_ms"),
        F.expr("unix_millis(last_seen_ts)").alias("last_seen_ts_ms"),
    )
    client = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=10000)
    try:
        docs = (campaign_document(r.asDict()) for r in rows.toLocalIterator())
        result = sync_campaigns(client["scamradar"]["campaigns"], docs, str(day))
    finally:
        client.close()
    print("CAMPAIGNS", day, result, flush=True)


def main() -> None:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="step", required=True)
    a = sub.add_parser("label")
    a.add_argument("--start", type=date.fromisoformat, required=True)
    a.add_argument("--end", type=date.fromisoformat, required=True)
    b = sub.add_parser("train")
    b.add_argument("--model-path", required=True)
    b.add_argument("--test-dates", type=int, default=1)
    b.add_argument("--holdout-sb", action="store_true", help="test = domain có nhãn Safe Browsing")
    b.add_argument("--sources", default="", help="nguồn nhãn dùng để train, ví dụ rule,official")
    e = sub.add_parser("sb-labels")
    e.add_argument("--csv", required=True)
    c = sub.add_parser("score")
    c.add_argument("--day", type=date.fromisoformat, required=True)
    c.add_argument("--model-path", required=True)
    c.add_argument("--version", default=None)
    d = sub.add_parser("campaigns")
    d.add_argument("--run-date", type=date.fromisoformat, default=None)
    args = p.parse_args()
    spark = SparkSession.builder.appName(f"batch_ml_{args.step}").getOrCreate()
    if os.environ.get("ENSURE_TABLE", "1") == "1":
        ensure_tables(spark)
    if args.step == "label":
        step_label(spark, args.start, args.end)
    elif args.step == "sb-labels":
        step_sb_labels(spark, args.csv)
    elif args.step == "campaigns":
        step_campaigns(spark, args.run_date)
    elif args.step == "train":
        step_train(
            spark,
            args.model_path,
            args.test_dates,
            [x for x in args.sources.split(",") if x],
            args.holdout_sb,
        )
    else:
        step_score(
            spark, args.day, args.model_path, args.version or args.model_path.rsplit("/", 1)[-1]
        )
    spark.stop()


if __name__ == "__main__":
    main()
