"""Nhãn Safe Browsing (CSV rút gọn do `labeling/sb_label.py` tạo) -> dòng của silver.labels."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.batch_ml.autolabel import LABEL_COLUMNS

CSV_SCHEMA = (
    "domain string, label string, label_source string, labeled_ts long, confidence double, "
    "threats string"
)


def sb_labels(spark: SparkSession, path: str) -> DataFrame:
    """Chỉ nhận nhãn hợp lệ của nguồn safe_browsing; một dòng mỗi domain."""
    raw = spark.read.csv(path, header=True, schema=CSV_SCHEMA)
    return (
        raw.where(
            (F.col("label_source") == "safe_browsing") & F.col("label").isin("phishing", "benign")
        )
        .select(
            F.col("domain").alias("registered_domain"),
            "label",
            "label_source",
            (F.col("labeled_ts") / 1000).cast("timestamp").alias("labeled_ts"),
            "confidence",
        )
        .dropDuplicates(["registered_domain"])
        .select(*LABEL_COLUMNS)
    )
