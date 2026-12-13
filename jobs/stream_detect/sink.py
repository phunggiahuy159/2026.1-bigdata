"""Ghi cảnh báo ra Kafka alerts.v1, MongoDB và Redis. Mọi lần ghi đều idempotent.

- Kafka: at-least-once theo contracts/kafka (người đọc khử trùng theo (domain, alert_ts)).
- MongoDB: `alerts` upsert theo _id = "{domain}|{alert_ts}"; `domains` dùng update pipeline,
  filter chỉ {_id}, chống ghi lùi theo speed.updated_ts (contracts/mongodb/README.md).
- Redis: SET giá trị tuyệt đối, ZADD GT, HSET; không INCR (contracts/redis/README.md).
Việc ghi chạy trên executor theo partition bằng pymongo/redis, không kéo dữ liệu về driver.
"""

from __future__ import annotations

import time
from collections.abc import Iterable

# Image Spark chạy Python 3.10: không có datetime.UTC (3.11), nên dùng timezone.utc.
from datetime import datetime, timezone  # noqa: UP017

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

COUNT_TTL_S = 172800  # cnt:{brand}:{minute}: 48 giờ
TOP_TTL_S = 7200  # top:suspicious:1h và :ts: 2 giờ
TOP_WINDOW_MS = 3600 * 1000
TOP_KEY = "top:suspicious:1h"
TOP_TS_KEY = "top:suspicious:1h:ts"

KAFKA_FIELDS = [
    "domain",
    "brand_id",
    "score",
    "reasons",
    "fqdn",
    "sha256",
    "alert_type",
    "prev_score",
    "alert_ts",
    "first_seen_ts",
    "cert_count",
    "rule_version",
]


def to_kafka_records(alerts: DataFrame) -> DataFrame:
    """key = domain gốc, value = JSON alerts.v1 (trường null bị bỏ nên trường tuỳ chọn vắng mặt)."""
    return alerts.select(
        F.col("domain").alias("key"),
        F.to_json(F.struct(*KAFKA_FIELDS)).alias("value"),
    )


def alert_documents(row: dict) -> tuple[dict, dict]:
    """Một cảnh báo -> (document `alerts`, trường speed của `domains`). Hàm thuần để test."""
    ts = int(row["alert_ts"])
    reasons = list(row["reasons"])
    alert = {
        "_id": f"{row['domain']}|{ts}",
        "domain": row["domain"],
        "score": int(row["score"]),
        "reasons": reasons,
        "alert_ts": ts,
        # BSON Date cho TTL index
        "created_at": datetime.fromtimestamp(ts / 1000, tz=timezone.utc),  # noqa: UP017
    }
    if row.get("brand_id"):
        alert["brand_id"] = row["brand_id"]
    if row.get("fqdn"):
        alert["fqdn"] = row["fqdn"]
    speed = {
        "score": int(row["score"]),
        "reasons": reasons,
        "first_seen_ts": int(row["first_seen_ts"]),
        "last_seen_ts": ts,
        "cert_count": int(row["cert_count"]),
        "rule_version": row["rule_version"],
        "updated_ts": ts,
    }
    return alert, speed


def speed_update(speed: dict, brand_id: str | None) -> list[dict]:
    """Update pipeline: thay cả khối speed (và brand_id) nếu bản mới không cũ hơn bản đang có."""
    newer = {"$or": [{"$not": ["$speed"]}, {"$gte": [speed["updated_ts"], "$speed.updated_ts"]}]}
    stage = {"speed": {"$cond": [newer, speed, "$speed"]}}
    if brand_id:
        stage["brand_id"] = {"$cond": [newer, brand_id, "$brand_id"]}
    return [{"$set": stage}]


def write_mongo(rows: Iterable[dict], db, prefix: str = "") -> int:
    """Ghi các cảnh báo vào `alerts` và `domains`; trả số dòng đã xử lý."""
    n = 0
    for row in rows:
        alert, speed = alert_documents(row)
        db[prefix + "alerts"].replace_one({"_id": alert["_id"]}, alert, upsert=True)
        db[prefix + "domains"].update_one(
            {"_id": row["domain"]}, speed_update(speed, row.get("brand_id")), upsert=True
        )
        n += 1
    return n


def write_top(rows: Iterable[dict], r) -> int:
    """top:suspicious:1h (ZADD GT) và hash :ts, rồi làm mới TTL. Trả số dòng đã ghi."""
    pipe = r.pipeline()
    n = 0
    for row in rows:
        pipe.zadd(TOP_KEY, {row["domain"]: int(row["score"])}, gt=True)
        pipe.hset(TOP_TS_KEY, row["domain"], int(row["alert_ts"]))
        n += 1
    if n:
        pipe.expire(TOP_KEY, TOP_TTL_S)
        pipe.expire(TOP_TS_KEY, TOP_TTL_S)
        pipe.execute()
    return n


def trim_top(r, newest_ts: int) -> int:
    """Gỡ domain có alert_ts cũ hơn 1 giờ so với alert_ts lớn nhất vừa ghi. Trả số domain gỡ."""
    cutoff = newest_ts - TOP_WINDOW_MS
    stale = [d for d, ts in r.hgetall(TOP_TS_KEY).items() if int(ts) < cutoff]
    if stale:
        pipe = r.pipeline()
        pipe.zrem(TOP_KEY, *stale)
        pipe.hdel(TOP_TS_KEY, *stale)
        pipe.execute()
    return len(stale)


def write_counts(rows: Iterable[dict], r) -> int:
    """cnt:{brand}:{minute} = tổng hiện tại (SET tuyệt đối, EX 48 giờ)."""
    pipe = r.pipeline()
    n = 0
    for row in rows:
        pipe.set(f"cnt:{row['brand_id']}:{row['minute']}", int(row["n"]), ex=COUNT_TTL_S)
        n += 1
    if n:
        pipe.execute()
    return n


def _rows(it) -> Iterable[dict]:
    return (r.asDict(recursive=True) for r in it)


def process_alerts_batch(alerts: DataFrame, batch_id: int, conf: dict) -> dict:
    """foreachBatch cho truy vấn cảnh báo: Kafka + MongoDB + Redis. `conf` là dict nhỏ, gửi được."""
    alerts = alerts.persist()
    try:
        newest = alerts.agg(F.max("alert_ts")).first()[0]
        if newest is None:
            return {"batch": batch_id, "alerts": 0}
        t0 = time.time()
        (
            to_kafka_records(alerts)
            .write.format("kafka")
            .option("kafka.bootstrap.servers", conf["kafka_bootstrap"])
            .option("topic", conf["alerts_topic"])
            .save()
        )

        def per_partition(it):
            import redis
            from pymongo import MongoClient

            rows = list(_rows(it))
            if not rows:
                return
            client = MongoClient(conf["mongodb_uri"], tz_aware=True, serverSelectionTimeoutMS=15000)
            try:
                write_mongo(rows, client[conf["mongodb_db"]], conf.get("mongodb_prefix", ""))
            finally:
                client.close()
            write_top(rows, redis.Redis.from_url(conf["redis_url"], decode_responses=True))

        t_kafka = time.time()
        alerts.foreachPartition(per_partition)  # Mongo rồi Redis, theo partition
        t_sinks = time.time()
        import redis

        trimmed = trim_top(redis.Redis.from_url(conf["redis_url"], decode_responses=True), newest)
        return {
            "batch": batch_id,
            "alerts": alerts.count(),
            "trimmed": trimmed,
            "kafka_done_ms": int(t_kafka * 1000),
            "kafka_s": round(t_kafka - t0, 2),
            "mongo_redis_s": round(t_sinks - t_kafka, 2),
        }
    finally:
        alerts.unpersist()


def process_counts_batch(counts: DataFrame, batch_id: int, conf: dict) -> dict:
    """foreachBatch cho truy vấn đếm (output mode update): SET cnt:{brand}:{minute}."""

    def per_partition(it):
        import redis

        write_counts(_rows(it), redis.Redis.from_url(conf["redis_url"], decode_responses=True))

    counts.foreachPartition(per_partition)
    return {"batch": batch_id, "windows": counts.count()}
