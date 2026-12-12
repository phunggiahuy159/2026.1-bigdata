"""Chấm điểm domain bằng PipelineModel và ghi khối `batch` của MongoDB `domains`.

Khối ghi theo contracts/mongodb (`batch` được $set cả khối, bản cũ không đè bản mới, không
replaceOne). Việc ghi chạy trên executor theo partition bằng pymongo, không kéo dữ liệu về driver.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from jobs.batch_ml.model import with_derived, with_probability

SCORE_COLUMNS = [
    "score_date",
    "registered_domain",
    "score",
    "reasons",
    "model_version",
    "scored_ts",
]
# Cờ giải thích đi kèm điểm (không phải đóng góp của mô hình, chỉ là tín hiệu đang bật)
REASON_FLAGS = {
    "brand_matched": "brand_match",
    "risky_tld": "risky_tld",
    "has_confusables": "confusables",
    "is_idn": "idn",
}


def score_frame(
    model: PipelineModel, features: DataFrame, model_version: str, now: datetime
) -> DataFrame:
    """Cột như gold.domain_scores; score = round(xác suất lừa đảo * 100), 0..100."""
    scored = with_probability(model, with_derived(features))
    flags = [F.when(F.col(c) == 1, F.lit(f"ml:{name}")) for c, name in REASON_FLAGS.items()]
    reasons = F.filter(F.array(F.lit(f"ml_prob:{model_version}"), *flags), lambda x: x.isNotNull())
    return scored.select(
        F.col("feature_date").alias("score_date"),
        "registered_domain",
        F.round(F.col("prob") * 100).cast("int").alias("score"),
        reasons.alias("reasons"),
        F.lit(model_version).alias("model_version"),
        F.lit(now).cast("timestamp").alias("scored_ts"),
    )


def batch_block(row: dict[str, Any]) -> dict[str, Any]:
    """Dòng gold.domain_scores (+ scored_ms) -> khối `batch` (campaign_id, anomaly_cluster: null)."""
    return {
        "score_date": str(row["score_date"]),
        "score": int(row["score"]),
        "reasons": list(row["reasons"]),
        "model_version": row["model_version"],
        "scored_ts": int(row["scored_ms"]),
        "campaign_id": None,
        "anomaly_cluster": None,
    }


def batch_update(new: dict[str, Any]) -> list[dict[str, Any]]:
    """Update pipeline của contract: chỉ thay khối cũ khi mới hơn (quy tắc 3)."""
    newer = {
        "$or": [
            {"$not": ["$batch"]},
            {"$gt": [new["score_date"], "$batch.score_date"]},
            {
                "$and": [
                    {"$eq": [new["score_date"], "$batch.score_date"]},
                    {"$gte": [new["scored_ts"], "$batch.scored_ts"]},
                ]
            },
        ]
    }
    return [{"$set": {"batch": {"$cond": [newer, new, "$batch"]}}}]


def write_partition(rows, coll) -> int:
    n = 0
    for r in rows:
        d = r.asDict()
        coll.update_one({"_id": d["registered_domain"]}, batch_update(batch_block(d)), upsert=True)
        n += 1
    return n


def write_mongo(scores: DataFrame, uri: str, database: str = "scamradar") -> None:
    def part(rows):
        from pymongo import MongoClient

        client = MongoClient(uri, serverSelectionTimeoutMS=10000)
        try:
            write_partition(rows, client[database]["domains"])
        finally:
            client.close()

    ms = F.expr("unix_millis(scored_ts)").alias("scored_ms")  # UTC, không phụ thuộc múi giờ máy
    scores.select(*SCORE_COLUMNS, ms).foreachPartition(part)
