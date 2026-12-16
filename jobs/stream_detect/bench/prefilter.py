"""Đo bộ lọc PREFILTER: recall so với không lọc, và thông lượng local mode (không đụng cụm).

Chạy: python -m jobs.stream_detect.bench.prefilter recall            (tập hồi quy trong tests/)
      python -m jobs.stream_detect.bench.prefilter recall <ct_raw.jsonl> <số dòng>
      python -m jobs.stream_detect.bench.prefilter speed <ct_raw.jsonl> <số dòng> on|off
Tên trong CSV dạng vô hiệu hoá `abc[.]com`; không mở domain nào.
"""

from __future__ import annotations

import csv
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from scamradar_core import Scorer, load_brands_text
from scamradar_core.brands import default_brands_path
from scamradar_core.domain import refang

from jobs.stream_detect.prefilter import build_prefilter_regex, prefilter_condition
from jobs.stream_detect.transform import RAW_SCHEMA, explode_names, score_names

ROOT = Path(__file__).resolve().parents[3]
MIN_SCORE = 40


def _spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("bench_prefilter")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )


def _csv_names() -> list[str]:
    names = []
    for f in ("sample_domains", "benign_domains", "brand_mentions"):
        with (ROOT / "tests/scamradar_core" / f"{f}.csv").open() as fh:
            names += [refang(r["domain"]) for r in csv.DictReader(fh)]
    return sorted(set(names))


def recall(spark, names: list[str], text: str) -> None:
    sc = Scorer(load_brands_text(text))
    regex = build_prefilter_regex(text)
    df = spark.createDataFrame([(n,) for n in names], "fqdn string")
    kept = {r.fqdn for r in df.where(prefilter_condition(F.col("fqdn"), regex)).collect()}
    scored = {n: sc.score(n) for n in names}
    hit = [n for n, r in scored.items() if r.score >= MIN_SCORE]
    brand = [n for n, r in scored.items() if r.brand_id and r.score > 0]
    lost_hit = [n for n in hit if n not in kept]
    lost_brand = [n for n in brand if n not in kept]
    lost_nb = [n for n in lost_hit if not scored[n].brand_id]
    print(
        f"names={len(names)} kept={len(kept)} ({len(kept) / len(names):.1%}) "
        f"alerts(score>={MIN_SCORE})={len(hit)} lost={len(lost_hit)} "
        f"| brand-matched={len(brand)} lost={len(lost_brand)} "
        f"| lost alerts with no brand={len(lost_nb)}"
    )
    for n in lost_brand[:20]:
        print("  lost brand-matched:", n.replace(".", "[.]"), scored[n].score, scored[n].reasons)
    for n in lost_nb[:5]:
        print("  lost non-brand alert:", n.replace(".", "[.]"), scored[n].score, scored[n].reasons)


def load_names(spark, path: str, n: int):
    raw = spark.read.schema(RAW_SCHEMA).json(path).limit(n)
    raw = raw.withColumn("event_time", (F.col("seen_ts") / 1000).cast("timestamp"))
    return explode_names(raw)


def main() -> None:
    mode = sys.argv[1]
    spark = _spark()
    text = default_brands_path().read_text(encoding="utf-8")
    if mode == "recall":
        if len(sys.argv) > 2:
            fq = load_names(spark, sys.argv[2], int(sys.argv[3])).select("fqdn").distinct()
            names = [r.fqdn for r in fq.collect()]
        else:
            names = _csv_names()
        recall(spark, names, text)
    else:
        bc = spark.sparkContext.broadcast(text)
        df = load_names(spark, sys.argv[2], int(sys.argv[3])).cache()
        total = df.count()
        pre = build_prefilter_regex(text) if sys.argv[4] == "on" else None
        t = time.time()
        out = score_names(df, bc, MIN_SCORE, pre)
        alerts = out.count()
        dt = time.time() - t
        print(
            f"prefilter={sys.argv[4]} names={total} alerts={alerts} {dt:.1f}s "
            f"{total / dt:.0f} names/s"
        )


if __name__ == "__main__":
    main()
