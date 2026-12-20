"""Điểm vào job gold: silver.* -> bốn bảng gold cho một ngày.

Bảng ghi: gold.domain_history, gold.brand_daily, gold.vn_daily, gold.brand_tld_pivot.

    spark-submit jobs/batch_features/gold_job.py --start 2026-12-12 --end 2026-12-12

Chạy lần lượt từng ngày theo thứ tự tăng dần (cộng dồn của domain_history cần ngày trước đã có).
Ghi chạy lại được: domain_history bằng MERGE theo (registered_domain, history_date); brand_daily,
vn_daily và brand_tld_pivot bằng overwritePartitions() partition ngày. Cần
silver.domain_features của ngày đó.
Biến môi trường: SILVER_TABLE, FEATURES_TABLE, HISTORY_TABLE, BRAND_TABLE, VN_TABLE,
PIVOT_TABLE, ENSURE_TABLE.
"""

from __future__ import annotations

import argparse
import os
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.batch_features.ddl_gold import ensure_tables
from jobs.batch_features.gold import (
    brand_daily_rows,
    brand_tld_pivot_rows,
    domain_history_rows,
    vn_daily_rows,
)
from jobs.batch_features.job import days

SILVER_TABLE = os.environ.get("SILVER_TABLE", "silver.cert_domains")
FEATURES_TABLE = os.environ.get("FEATURES_TABLE", "silver.domain_features")
HISTORY_TABLE = os.environ.get("HISTORY_TABLE", "gold.domain_history")
BRAND_TABLE = os.environ.get("BRAND_TABLE", "gold.brand_daily")
VN_TABLE = os.environ.get("VN_TABLE", "gold.vn_daily")
PIVOT_TABLE = os.environ.get("PIVOT_TABLE", "gold.brand_tld_pivot")


def merge_history(spark: SparkSession, rows: DataFrame, table: str) -> None:
    rows.createOrReplaceTempView("history_updates")
    spark.sql(
        f"""
        MERGE INTO {table} t USING history_updates s
        ON t.registered_domain = s.registered_domain AND t.history_date = s.history_date
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def run_iceberg(spark: SparkSession, start: date, end: date) -> None:
    if os.environ.get("ENSURE_TABLE", "1") == "1":
        ensure_tables(spark)
    for day in days(start, end):
        history = spark.read.table(HISTORY_TABLE)
        rows = domain_history_rows(spark.read.table(SILVER_TABLE), history, day)
        merge_history(spark, rows, HISTORY_TABLE)
        today = spark.read.table(HISTORY_TABLE).where(F.col("history_date") == F.lit(day))
        feats = spark.read.table(FEATURES_TABLE).where(F.col("feature_date") == F.lit(day))
        brand_daily_rows(feats, today, day).writeTo(BRAND_TABLE).overwritePartitions()
        vn_daily_rows(feats, today, day).writeTo(VN_TABLE).overwritePartitions()
        brand_tld_pivot_rows(feats, day).writeTo(PIVOT_TABLE).overwritePartitions()
        print("GOLD_DAY", day, flush=True)
    for t in (HISTORY_TABLE, BRAND_TABLE, VN_TABLE, PIVOT_TABLE):
        print("GOLD_ROWS", t, spark.table(t).count(), flush=True)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    args = p.parse_args()
    spark = (
        SparkSession.builder.appName("batch_gold")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    run_iceberg(spark, args.start, args.end)


if __name__ == "__main__":
    main()
