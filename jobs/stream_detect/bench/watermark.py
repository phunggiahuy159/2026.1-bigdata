"""Thí nghiệm watermark 1/5/15 phút (cục bộ, local[2], không đụng cụm).

Nguồn: bản ghi `ct.raw` đã trích (sha256, seen_ts, all_domains) trong file JSONL. Thứ tự đến được
dựng lại: 5% bản ghi bị trễ ngẫu nhiên 0-20 phút (seed cố định) để mô phỏng một collector chậm; phần
còn lại đến đúng thứ tự seen_ts. Mỗi tệp đầu vào là một micro-batch (maxFilesPerTrigger=1).
Chạy: python -m jobs.stream_detect.bench.watermark <ct_raw_small.jsonl> <watermark> [<watermark>...]
In ra một dòng JSON mỗi mức watermark. Số liệu lấy từ StreamingQueryProgress.
"""

from __future__ import annotations

import json
import random
import shutil
import sys
import tempfile
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from jobs.stream_detect.transform import RAW_SCHEMA, dedupe_certs

LATE_FRACTION, MAX_DELAY_MS, CHUNK = 0.05, 20 * 60_000, 2000


def build_input(src: Path, out: Path) -> int:
    rng = random.Random(7)
    rows = [json.loads(line) for line in src.open()]
    keyed = []
    for r in rows:
        late = rng.uniform(0, MAX_DELAY_MS) if rng.random() < LATE_FRACTION else 0
        keyed.append((r["seen_ts"] + late, r))
    keyed.sort(key=lambda kr: kr[0])  # thứ tự đến
    for i in range(0, len(keyed), CHUNK):
        with (out / f"part-{i // CHUNK:05d}.json").open("w") as f:
            f.writelines(json.dumps(r) + "\n" for _, r in keyed[i : i + CHUNK])
    return len(rows)


def run(spark, indir: Path, ckpt: Path, delay: str) -> dict:
    src = spark.readStream.schema(RAW_SCHEMA).option("maxFilesPerTrigger", 1).json(str(indir))
    src = src.withColumn("event_time", (F.col("seen_ts") / 1000).cast("timestamp"))
    agg = dedupe_certs(src, delay).groupBy(F.window("event_time", "1 minute")).count()
    emitted = []  # (windowEnd ms, event time lớn nhất đã thấy lúc phát ms)
    state = {"max_ms": 0}

    def on_batch(df, _id):
        for r in df.collect():  # chỉ vài cửa sổ mỗi batch
            emitted.append((int(r["window"]["end"].timestamp() * 1000), state["max_ms"]))

    q = (
        agg.writeStream.outputMode("append")
        .foreachBatch(on_batch)
        .option("checkpointLocation", str(ckpt))
        .start()
    )
    dropped = state_rows = state_bytes = 0
    t0 = time.time()
    seen_batches = set()
    while q.isActive:
        for p in q.recentProgress:
            if p["batchId"] in seen_batches:
                continue
            seen_batches.add(p["batchId"])
            mx = p.get("eventTime", {}).get("max")
            if mx:
                state["max_ms"] = (
                    int(time.mktime(time.strptime(mx[:19], "%Y-%m-%dT%H:%M:%S")) * 1000)
                    - time.timezone * 1000
                )
            ops = p["stateOperators"]
            dropped += sum(o.get("numRowsDroppedByWatermark", 0) for o in ops)
            state_rows = max(state_rows, sum(o["numRowsTotal"] for o in ops))
            state_bytes = max(state_bytes, sum(o["memoryUsedBytes"] for o in ops))
        if not q.status["isDataAvailable"] and not q.status["isTriggerActive"] and seen_batches:
            if time.time() - t0 > 5 and q.lastProgress and q.lastProgress["numInputRows"] == 0:
                break
        time.sleep(1)
    q.stop()
    lag = sorted((m - e) / 1000 for e, m in emitted)
    return {
        "watermark": delay,
        "batches": len(seen_batches),
        "dropped_rows": dropped,
        "windows_emitted": len(lag),
        "emit_lag_s_p50": lag[len(lag) // 2] if lag else None,
        "emit_lag_s_p95": lag[int(len(lag) * 0.95)] if lag else None,
        "state_rows_max": state_rows,
        "state_bytes_max": state_bytes,
    }


def main() -> None:
    src, delays = Path(sys.argv[1]), sys.argv[2:]
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("bench_watermark")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    tmp = Path(tempfile.mkdtemp(prefix="wm_"))
    (tmp / "in").mkdir()
    total = build_input(src, tmp / "in")
    for d in delays:
        res = run(spark, tmp / "in", tmp / f"ck_{d.replace(' ', '_')}", d)
        res["input_rows"] = total
        print(json.dumps(res), flush=True)
    shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
