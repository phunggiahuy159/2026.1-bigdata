"""Đo thông lượng stream_detect ở local mode (không Kafka, không cụm, không mở domain nào).

Nguồn: bản ghi `ct.raw` đã trích (JSONL: sha256, seen_ts, update_type, all_domains), cắt thành tệp
CHUNK dòng; mỗi tệp là một micro-batch (maxFilesPerTrigger=1). Các truy vấn dùng đúng biến đổi của
job (parse, dedupe, explode, PREFILTER, score, track_domains/counts_stream/totals_stream); sink là
thao tác đếm nên không đo Mongo, Redis, Kafka. Mỗi truy vấn đọc nguồn riêng như trong job.
Chạy: python -m jobs.stream_detect.bench.throughput <ct_raw.jsonl> <số dòng> <chunk> <q1,q2> [cache]
      q: alerts | counts | totals;  `cache` bật bộ nhớ đệm điểm theo fqdn (SCORE_CACHE=1)
In một dòng JSON: tổng thời gian, dòng/giây (mỗi truy vấn), thời gian mỗi micro-batch.
"""

from __future__ import annotations

import json
import os
import shutil
import statistics
import sys
import tempfile
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from scamradar_core.brands import default_brands_path

from jobs.stream_detect.job import counts_stream, totals_stream
from jobs.stream_detect.prefilter import build_prefilter_regex
from jobs.stream_detect.state import track_domains
from jobs.stream_detect.transform import (
    RAW_SCHEMA,
    dedupe_certs,
    explode_names,
    score_names,
)


def build_input(src: Path, out: Path, n: int, chunk: int) -> int:
    rows = []
    with src.open() as f:
        for line in f:
            rows.append(line)
            if len(rows) >= n:
                break
    for i in range(0, len(rows), chunk):
        (out / f"part-{i // chunk:05d}.json").write_text("".join(rows[i : i + chunk]))
    return len(rows)


def main() -> None:
    src, n, chunk, queries = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
    os.environ["SCORE_CACHE"] = "1" if "cache" in sys.argv[5:] else "0"
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("bench_throughput")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    text = default_brands_path().read_text(encoding="utf-8")
    bc = spark.sparkContext.broadcast(text)
    pre = build_prefilter_regex(text)
    tmp = Path(tempfile.mkdtemp(prefix="thr_"))
    (tmp / "in").mkdir()
    total = build_input(src, tmp / "in", n, chunk)

    def scored():
        raw = (
            spark.readStream.schema(RAW_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(tmp / "in"))
        )
        raw = raw.withColumn("event_time", (F.col("seen_ts") / 1000).cast("timestamp"))
        return score_names(explode_names(dedupe_certs(raw, "5 minutes")), bc, 40, pre)

    def start(name):
        if name == "alerts":
            df, mode = track_domains(scored(), "bench"), "append"
        elif name == "counts":
            df, mode = counts_stream(scored()), "update"
        else:
            df, mode = totals_stream(scored()), "complete"
        return (
            df.writeStream.outputMode(mode)
            .foreachBatch(lambda d, i: d.count())
            .option("checkpointLocation", str(tmp / f"ck_{name}"))
            .start()
        )

    t0 = time.time()
    qs = {name: start(name) for name in queries.split(",")}
    while any(q.isActive for q in qs.values()):
        time.sleep(1)
        if time.time() - t0 > 3000:
            break
        done = all(
            not q.status["isTriggerActive"]
            and not q.status["isDataAvailable"]
            and sum(p["numInputRows"] for p in q.recentProgress) >= total
            for q in qs.values()
        )
        if done:
            break
    wall = time.time() - t0
    res = {"queries": queries, "cache": os.environ["SCORE_CACHE"], "certs": total, "chunk": chunk}
    res["wall_s"] = round(wall, 1)
    res["certs_per_s_all_queries"] = round(total / wall)
    for name, q in qs.items():
        ms = [p["durationMs"]["triggerExecution"] for p in q.recentProgress if p["numInputRows"]]
        res[name] = {
            "batches": len(ms),
            "batch_s_median": round(statistics.median(ms) / 1000, 2) if ms else None,
        }
        q.stop()
    print(json.dumps(res))
    spark.stop()
    shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
