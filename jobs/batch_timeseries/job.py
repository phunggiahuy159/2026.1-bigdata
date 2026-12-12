"""Điểm vào job batch_timeseries: MongoDB `alerts` -> gold.alert_hourly.

    spark-submit jobs/batch_timeseries/job.py --days 7

Số cảnh báo theo (thương hiệu, giờ) được MongoDB cộng sẵn bằng aggregation (collection alerts giữ
tối đa 30 ngày nhờ TTL), nên chỉ vài nghìn dòng đi qua driver; phần cửa sổ trượt và z-score chạy
bằng Spark. Cấu hình: MONGODB_URI (bắt buộc), ALERT_HOURLY_TABLE (mặc định gold.alert_hourly).
Ghi chạy lại được: `overwritePartitions()` thay đúng các ngày có dữ liệu trong lần chạy.
"""

from __future__ import annotations

import argparse
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from jobs.batch_timeseries.ddl import ensure_table
from jobs.batch_timeseries.transforms import densify, flag_spikes

TABLE = os.environ.get("ALERT_HOURLY_TABLE", "gold.alert_hourly")
HOUR_MS = 3600 * 1000


def mongo_hourly(uri: str, since_ms: int) -> list[tuple[str, int, int]]:
    """(brand_id, alert_ts đầu giờ ms, số cảnh báo): cộng ở phía MongoDB."""
    from pymongo import MongoClient

    client = MongoClient(uri, serverSelectionTimeoutMS=10000)
    try:
        hour_start = {"$subtract": ["$alert_ts", {"$mod": ["$alert_ts", HOUR_MS]}]}
        pipeline = [
            {"$match": {"alert_ts": {"$gte": since_ms}, "brand_id": {"$ne": None}}},
            {"$group": {
                "_id": {"b": "$brand_id", "h": hour_start},
                "n": {"$sum": 1},
            }},
        ]  # fmt: skip
        return [(d["_id"]["b"], int(d["_id"]["h"]), int(d["n"])) for d in
                client["scamradar"]["alerts"].aggregate(pipeline)]  # fmt: skip
    finally:
        client.close()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--window-hours", type=int, default=24)
    p.add_argument("--z", type=float, default=3.0)
    p.add_argument("--min-count", type=int, default=5)
    args = p.parse_args()
    spark = SparkSession.builder.appName("batch_timeseries").getOrCreate()
    if os.environ.get("ENSURE_TABLE", "1") == "1":
        ensure_table(spark)
    since = int(time.time() * 1000) - args.days * 24 * HOUR_MS
    rows = mongo_hourly(os.environ["MONGODB_URI"], since)
    hourly = spark.createDataFrame(rows, "brand_id string, hour_ms long, alert_count long")
    hourly = hourly.select(
        "brand_id", (F.col("hour_ms") / 1000).cast("timestamp").alias("hour_ts"), "alert_count"
    )
    out = flag_spikes(densify(hourly), args.window_hours, args.z, args.min_count)
    out.writeTo(TABLE).overwritePartitions()
    spikes = out.where("is_spike").count()
    print("TS_ROWS", out.count(), "SPIKES", spikes, flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
