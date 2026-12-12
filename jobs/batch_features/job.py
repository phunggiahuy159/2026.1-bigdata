"""Điểm vào job batch_features: silver.cert_domains -> silver.domain_features, theo ngày UTC.

Trên cụm (xem jobs/batch_features/k8s/batch-features.yaml), mỗi lần một ngày:
    spark-submit jobs/batch_features/job.py --start 2026-12-12 --end 2026-12-12
Nhiều ngày thì job chạy lần lượt từng ngày (mỗi ngày một lần ghi) để giữ RAM nhỏ.

Ghi chạy lại được: `overwritePartitions()` thay đúng partition feature_date của ngày đã tính,
partition ngày khác giữ nguyên; chạy lại cho cùng kết quả. Hạt (domain, ngày) không vượt khỏi ngày
nên không cần MERGE.

Cấu hình: SILVER_TABLE (mặc định silver.cert_domains), FEATURES_TABLE (mặc định
silver.domain_features), ENSURE_TABLE (mặc định 1). Bắt buộc spark.sql.session.timeZone=UTC.
Executor phải import được `jobs` và `scamradar_core` (PYTHONPATH có sẵn trong image).

Chạy local trên Parquet của batch_silver (xem README):
    PYTHONPATH=.:libs python -m jobs.batch_features.job --start 2026-10-22 --end 2026-10-22 \
        --source-parquet /tmp/silver_cert_domains --sink-path /tmp/domain_features
"""

from __future__ import annotations

import argparse
import os
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession

from jobs.batch_features.ddl import ensure_table
from jobs.batch_features.transforms import build_domain_features

SILVER_TABLE = os.environ.get("SILVER_TABLE", "silver.cert_domains")
FEATURES_TABLE = os.environ.get("FEATURES_TABLE", "silver.domain_features")


def days(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"end {end} trước start {start}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def run_iceberg(spark: SparkSession, start: date, end: date) -> None:
    if os.environ.get("ENSURE_TABLE", "1") == "1":
        ensure_table(spark)
    for day in days(start, end):
        rows = build_domain_features(spark.read.table(SILVER_TABLE), day)
        rows.writeTo(FEATURES_TABLE).overwritePartitions()
        print("FEATURES_DAY", day, flush=True)
    print("FEATURES_ROWS", FEATURES_TABLE, spark.table(FEATURES_TABLE).count(), flush=True)


def run_local(
    spark: SparkSession, source: DataFrame, sink_path: str, start: date, end: date
) -> None:
    for day in days(start, end):
        out = build_domain_features(source, day)
        out.write.mode("overwrite").parquet(f"{sink_path}/feature_date={day}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, required=True, help="YYYY-MM-DD, UTC")
    p.add_argument(
        "--end", type=date.fromisoformat, required=True, help="YYYY-MM-DD, UTC, gồm cả ngày này"
    )
    p.add_argument("--source-parquet", help="chạy local: Parquet silver.cert_domains")
    p.add_argument("--sink-path", help="chạy local: thư mục Parquet đầu ra")
    args = p.parse_args()
    if bool(args.source_parquet) != bool(args.sink_path):
        p.error("--source-parquet và --sink-path phải đi cùng nhau")
    builder = SparkSession.builder.appName("batch_features").config(
        "spark.sql.session.timeZone", "UTC"
    )
    if args.source_parquet:
        builder = builder.master("local[2]").config("spark.ui.enabled", "false")
    spark = builder.getOrCreate()
    if args.source_parquet:
        run_local(
            spark, spark.read.parquet(args.source_parquet), args.sink_path, args.start, args.end
        )
    else:
        run_iceberg(spark, args.start, args.end)


if __name__ == "__main__":
    main()
