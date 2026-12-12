"""Điểm vào job batch_graph: silver.enrichment (hoặc silver.domain_features) -> gold.campaigns.

    spark-submit jobs/batch_graph/job.py --run-date 2026-12-12 [--source auto|enrichment|token]

Jar GraphFrames đã có trong image Spark (docker/spark/jars.txt). Cần thư mục checkpoint
(GRAPH_CHECKPOINT, mặc định s3a://checkpoints/batch_graph). Ghi gold.campaigns bằng
overwritePartitions() partition run_date (chạy lại cùng ngày thay đúng partition đó).
`--source auto`: dùng enrichment nếu bảng có dòng, không thì dùng token (xem transforms.py).
Biến môi trường: ENRICHMENT_TABLE, FEATURES_TABLE, HISTORY_TABLE, CAMPAIGNS_TABLE, ENSURE_TABLE.
"""

from __future__ import annotations

import argparse
import os
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.batch_graph.ddl import ensure_table
from jobs.batch_graph.transforms import build_campaigns, infra_edges, token_edges

ENRICHMENT_TABLE = os.environ.get("ENRICHMENT_TABLE", "silver.enrichment")
FEATURES_TABLE = os.environ.get("FEATURES_TABLE", "silver.domain_features")
HISTORY_TABLE = os.environ.get("HISTORY_TABLE", "gold.domain_history")
CAMPAIGNS_TABLE = os.environ.get("CAMPAIGNS_TABLE", "gold.campaigns")


def domain_info(spark: SparkSession, domains: DataFrame) -> DataFrame:
    """brands, first_seen_ts, last_seen_ts cho mỗi domain gốc, từ features và history."""
    hist = (
        spark.read.table(HISTORY_TABLE)
        .groupBy("registered_domain")
        .agg(
            F.min("first_seen_ts").alias("first_seen_ts"),
            F.max("last_seen_ts").alias("last_seen_ts"),
        )
    )
    brands = (
        spark.read.table(FEATURES_TABLE)
        .where(~F.col("is_official_domain"))
        .groupBy("registered_domain")
        .agg(F.array_distinct(F.flatten(F.collect_list("brands"))).alias("brands"))
    )
    return domains.join(hist, "registered_domain", "left").join(brands, "registered_domain", "left")


def run_iceberg(spark: SparkSession, run_date: date, source: str, max_degree: int) -> None:
    if os.environ.get("ENSURE_TABLE", "1") == "1":
        ensure_table(spark)
    has_table = spark.catalog.tableExists(ENRICHMENT_TABLE)
    use_enrichment = source == "enrichment" or (
        source == "auto" and has_table and not spark.read.table(ENRICHMENT_TABLE).isEmpty()
    )
    if use_enrichment:
        edges = infra_edges(spark.read.table(ENRICHMENT_TABLE))
    else:
        edges = token_edges(spark.read.table(FEATURES_TABLE))
    print("GRAPH_SOURCE", "enrichment" if use_enrichment else "token", flush=True)
    domains = edges.select(F.col("src").alias("registered_domain")).distinct()
    out = build_campaigns(
        edges,
        domain_info(spark, domains),
        run_date,
        os.environ.get("GRAPH_CHECKPOINT", "s3a://checkpoints/batch_graph"),
        max_degree,
    )
    out.writeTo(CAMPAIGNS_TABLE).overwritePartitions()
    print("CAMPAIGNS_ROWS", spark.table(CAMPAIGNS_TABLE).count(), flush=True)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--run-date", type=date.fromisoformat, required=True)
    p.add_argument("--source", choices=["auto", "enrichment", "token"], default="auto")
    p.add_argument("--max-degree", type=int, default=50)
    args = p.parse_args()
    spark = (
        SparkSession.builder.appName("batch_graph")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    run_iceberg(spark, args.run_date, args.source, args.max_degree)


if __name__ == "__main__":
    main()
