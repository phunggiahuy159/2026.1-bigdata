"""Đối chiếu exactly-once của stream_bronze sau thí nghiệm kill driver (xem docs/benchmarks).

Bảng thử và khoảng offset cố định của ct.raw được so với chính Kafka: số dòng, số cặp
(partition, offset) khác nhau, số sha256 khác nhau; cộng kiểm không batch nào commit hai lần.
Không đụng bronze.ct_certs thật. Dùng:
  spark-submit eos_check.py --table bronze_test.ct_certs_eos --start '{"0":100,...}' --end '{...}'
  spark-submit eos_check.py --table ... --checkpoint s3a://checkpoints/eos_test --cleanup-only
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def parse_offsets(text: str) -> dict[int, int]:
    return {int(k): int(v) for k, v in json.loads(text).items()}


def expected_total(start: dict[int, int], end: dict[int, int]) -> int:
    return sum(end[p] - start[p] for p in end)


def in_range(start: dict[int, int], end: dict[int, int], part: str, off: str):
    """Điều kiện cột: offset nằm trong [start, end) của đúng partition."""
    return reduce(
        lambda a, b: a | b,
        [(F.col(part) == p) & (F.col(off) >= start[p]) & (F.col(off) < end[p]) for p in end],
    )


def verify(table: dict, kafka: dict, expected: int) -> list[str]:
    """Danh sách vi phạm; rỗng nghĩa là không mất, không trùng, khớp Kafka."""
    problems = []
    if kafka["rows"] != expected:
        problems.append(f"Kafka có {kafka['rows']} bản ghi trong khoảng, kỳ vọng {expected}")
    if table["rows"] != table["distinct_offsets"]:
        problems.append(
            f"trùng: {table['rows']} dòng nhưng {table['distinct_offsets']} offset khác nhau"
        )
    if table["distinct_offsets"] != kafka["rows"]:
        problems.append(
            f"mất: {table['distinct_offsets']} offset trong bảng, {kafka['rows']} trong Kafka"
        )
    if table["distinct_sha256"] != kafka["distinct_sha256"]:
        problems.append(
            f"sha256 khác nhau: bảng {table['distinct_sha256']}, Kafka {kafka['distinct_sha256']}"
        )
    if table["sha_missing_from_table"] or table["sha_not_in_kafka"]:
        problems.append(
            f"sha256 lệch: thiếu {table['sha_missing_from_table']}, "
            f"thừa {table['sha_not_in_kafka']}"
        )
    if table["double_commits"]:
        problems.append(
            f"{table['double_commits']} cặp (query_id, batch_id) commit nhiều hơn một lần"
        )
    return problems


def kafka_range(spark: SparkSession, bootstrap: str, topic: str, start, end) -> DataFrame:
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", json.dumps({topic: {str(p): o for p, o in start.items()}}))
        .option("endingOffsets", json.dumps({topic: {str(p): o for p, o in end.items()}}))
        .load()
    )


def collect_stats(spark: SparkSession, table: str, bootstrap: str, topic: str, start, end):
    k = kafka_range(spark, bootstrap, topic, start, end).select(
        F.col("key").cast("string").alias("sha256"), "partition", "offset"
    )
    t = spark.table(table).where(in_range(start, end, "kafka_partition", "kafka_offset"))
    t = t.select("sha256", "kafka_partition", "kafka_offset")
    k_shas = k.select("sha256").distinct()
    t_shas = t.select("sha256").distinct()
    snaps = spark.sql(
        f"SELECT summary['bronze.query_id'] q, summary['bronze.batch_id'] b FROM {table}.snapshots "
        "WHERE summary['bronze.batch_id'] IS NOT NULL"
    )
    table_stats = {
        "rows": t.count(),
        "distinct_offsets": t.select("kafka_partition", "kafka_offset").distinct().count(),
        "distinct_sha256": t_shas.count(),
        "sha_missing_from_table": k_shas.subtract(t_shas).count(),
        "sha_not_in_kafka": t_shas.subtract(k_shas).count(),
        "double_commits": snaps.groupBy("q", "b").count().where("count > 1").count(),
        "snapshots": snaps.count(),
        "query_ids": snaps.select("q").distinct().count(),
        "table_total_rows": spark.table(table).count(),
    }
    kafka_stats = {"rows": k.count(), "distinct_sha256": k_shas.count()}
    return table_stats, kafka_stats


def cleanup(spark: SparkSession, table: str, checkpoint: str | None) -> None:
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    except Exception as e:  # noqa: BLE001  Lakekeeper có thể từ chối purge; bỏ PURGE rồi kiểm dung lượng
        print(
            f"[eos_check] PURGE bị từ chối ({type(e).__name__}), thử DROP TABLE thường", flush=True
        )
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    if checkpoint:
        jvm = spark._jvm
        path = jvm.org.apache.hadoop.fs.Path(checkpoint)
        fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
        print(f"[eos_check] xoá checkpoint {checkpoint}: {fs.delete(path, True)}", flush=True)
    print(f"[eos_check] đã xoá bảng {table}", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", required=True)
    ap.add_argument("--start")
    ap.add_argument("--end")
    ap.add_argument("--topic", default="ct.raw")
    ap.add_argument("--checkpoint")
    ap.add_argument("--cleanup-only", action="store_true")
    args = ap.parse_args()
    if "bronze.ct_certs" in args.table.replace("bronze_test.", ""):
        sys.exit("từ chối: không chạy trên bảng bronze.ct_certs thật")
    spark = SparkSession.builder.appName("eos_check").getOrCreate()
    if args.cleanup_only:
        cleanup(spark, args.table, args.checkpoint)
        return 0
    start, end = parse_offsets(args.start), parse_offsets(args.end)
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "bigd-kafka-kafka-bootstrap.kafka.svc:9092")
    table_stats, kafka_stats = collect_stats(spark, args.table, bootstrap, args.topic, start, end)
    problems = verify(table_stats, kafka_stats, expected_total(start, end))
    print("EOS_TABLE " + json.dumps(table_stats), flush=True)
    print("EOS_KAFKA " + json.dumps(kafka_stats), flush=True)
    print("EOS_RESULT " + ("PASS" if not problems else "FAIL " + "; ".join(problems)), flush=True)
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
