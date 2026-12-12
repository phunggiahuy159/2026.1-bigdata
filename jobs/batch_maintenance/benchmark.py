# ruff: noqa: E501  (câu SQL và bảng Markdown dài)
"""Benchmark kỹ thuật tối ưu Spark trên dữ liệu tổng hợp: ghi Markdown cho docs/benchmarks/batch.md.

    ICEBERG_JAR=<iceberg-spark-runtime-3.5_2.12-1.10.1.jar> PYTHONPATH=.:libs \
        python -m jobs.batch_maintenance.benchmark --rows 3000000 --out /tmp/bench.md

So sánh công bằng: cùng dữ liệu, cùng SparkSession (local[2], driver 2g), mỗi cấu hình chạy
`--repeat` lần lấy trung vị; chạy một lần khởi động trước. Shuffle bytes lấy từ REST API của
Spark UI (tổng shuffleWriteBytes các stage sinh ra trong lần chạy). Bốn thí nghiệm:
  1. broadcast hash join và sort-merge join (bảng nhỏ join bảng lớn);
  2. bucketing: hai bảng Iceberg bucket(32, domain) join không shuffle và hai bảng không bucket;
  3. partition pruning: lọc theo cert_ts trên bảng days(cert_ts) và bảng không partition;
  4. cache: ba phép tổng hợp trên cùng một DataFrame đã tính, có và không cache().
"""

from __future__ import annotations

import argparse
import io
import json
import os
import statistics
import tempfile
import time
import urllib.request
from contextlib import redirect_stdout

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def session(warehouse: str) -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName("batch_benchmark")
        .config("spark.driver.memory", "2g")
        .config("spark.jars", os.environ["ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", warehouse)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.sql.adaptive.enabled", "false")  # cố định kế hoạch để so sánh đúng
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.sources.v2.bucketing.enabled", "true")
        .config("spark.sql.iceberg.planning.preserve-data-grouping", "true")
        .config("spark.sql.requireAllClusterKeysForCoPartition", "false")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def shuffle_bytes(spark: SparkSession) -> int:
    time.sleep(0.5)  # số đo stage cập nhật bất đồng bộ vào REST API
    url = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/stages"
    with urllib.request.urlopen(url, timeout=10) as r:  # noqa: S310  (UI cục bộ của chính phiên này)
        stages = json.load(r)
    return sum(s.get("shuffleWriteBytes", 0) for s in stages)


def measure(spark: SparkSession, action, repeat: int) -> dict:
    action()  # khởi động: nạp lớp, metadata
    times, shuffles = [], []
    for _ in range(repeat):
        before = shuffle_bytes(spark)
        t0 = time.perf_counter()
        action()
        times.append(time.perf_counter() - t0)
        shuffles.append(shuffle_bytes(spark) - before)
    return {
        "median_s": statistics.median(times),
        "min_s": min(times),
        "max_s": max(times),
        "shuffle_mb": statistics.median(shuffles) / 2**20,
    }


def formatted_plan(df: DataFrame, max_lines: int = 40) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain("formatted")
    lines = buf.getvalue().splitlines()
    return "\n".join(lines[:max_lines] + (["..."] if len(lines) > max_lines else []))


def make_data(spark: SparkSession, rows: int, domains: int) -> tuple[DataFrame, DataFrame]:
    """certs: `rows` dòng, `domains` domain, 14 ngày; dim: một dòng cho mỗi domain."""
    certs = (
        spark.range(rows)
        .select(
            F.concat(
                F.lit("fixture-"),
                (F.col("id") * 2654435761 % domains).cast("string"),
                F.lit(".top"),
            ).alias("registered_domain"),
            (F.lit(1_765_497_600) + (F.col("id") * 7919 % (14 * 86400)))
            .cast("timestamp")
            .alias("cert_ts"),
            F.concat(F.lit("CA "), (F.col("id") % 7).cast("string")).alias("issuer_o"),
            (F.col("id") % 5 + 1).cast("int").alias("san_count"),
        )
        .repartition(8)
    )
    dim = (
        spark.range(domains)
        .select(
            F.concat(F.lit("fixture-"), F.col("id").cast("string"), F.lit(".top")).alias(
                "registered_domain"
            ),
            (F.col("id") % 40).cast("string").alias("brand_id"),
            (F.col("id") % 11).cast("int").alias("age_days"),
        )
        .repartition(8)
    )
    return certs, dim


def render(title: str, desc: str, rows: list[tuple[str, dict, DataFrame | None]]) -> str:
    out = [f"### {title}", "", desc, ""]
    out += [
        "| Cấu hình | Trung vị (s) | Min–max (s) | Shuffle write (MB) |",
        "| --- | --- | --- | --- |",
    ]
    for name, m, _ in rows:
        out.append(
            f"| {name} | {m['median_s']:.2f} | {m['min_s']:.2f}–{m['max_s']:.2f} | {m['shuffle_mb']:.1f} |"
        )
    out.append("")
    for name, _, df in rows:
        if df is not None:
            out += [
                f'<details><summary>explain("formatted"): {name}</summary>',
                "",
                "```",
                formatted_plan(df),
                "```",
                "",
                "</details>",
                "",
            ]
    return "\n".join(out)


def to_parquet(spark: SparkSession, root: str, rows: int, domains: int) -> tuple[str, str]:
    certs, dim = make_data(spark, rows, domains)
    certs.write.mode("overwrite").parquet(f"{root}/certs")
    dim.write.mode("overwrite").parquet(f"{root}/dim")
    return f"{root}/certs", f"{root}/dim"


def row(name: str, spark: SparkSession, build, repeat: int):
    """Một dòng kết quả. `build` dựng lại DataFrame mỗi lần: Spark dùng lại file shuffle của cùng
    một DataFrame giữa hai action (stage bị bỏ qua), làm thời gian lần sau nhỏ giả tạo."""
    return name, measure(spark, lambda: build().collect(), repeat), build()


def exp_broadcast(spark, certs_path, dim_path, repeat):
    def q(kind):
        def build():
            certs, dim = spark.read.parquet(certs_path), spark.read.parquet(dim_path)
            small = dim.where("age_days = 0").limit(4000)  # bảng nhỏ ~4 nghìn dòng
            small = F.broadcast(small) if kind == "bhj" else small.hint("merge")
            return certs.join(small, "registered_domain").groupBy("brand_id").count()

        return build

    n = spark.read.parquet(certs_path).count()
    return render(
        "1. Broadcast hash join so với sort-merge join",
        f"Bảng lớn {n:,} dòng join bảng nhỏ khoảng 4.000 dòng trên `registered_domain`, rồi "
        "`groupBy(brand_id).count()`. Đọc từ Parquet; tắt AQE và `autoBroadcastJoinThreshold` "
        "để plan chỉ đổi theo hint.",
        [
            row("sort-merge join (hint merge)", spark, q("smj"), repeat),
            row("broadcast hash join (broadcast)", spark, q("bhj"), repeat),
        ],
    )


def create_iceberg(spark, name: str, path: str, part: str, order: str) -> None:
    spark.sql(f"DROP TABLE IF EXISTS local.bench.{name}")
    spark.read.parquet(path).createOrReplaceTempView("src")
    spark.sql(
        f"CREATE TABLE local.bench.{name} USING iceberg {part} AS SELECT * FROM src ORDER BY {order}"
    )


def exp_bucketing(spark, certs_path, dim_path, repeat):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bench")
    bucket = "PARTITIONED BY (bucket(32, registered_domain))"
    create_iceberg(spark, "c_b", certs_path, bucket, "registered_domain")
    create_iceberg(spark, "d_b", dim_path, bucket, "registered_domain")
    create_iceberg(spark, "c_p", certs_path, "", "registered_domain")
    create_iceberg(spark, "d_p", dim_path, "", "registered_domain")

    def q(c, d):
        def build():
            j = spark.table(f"local.bench.{c}").join(
                spark.table(f"local.bench.{d}"), "registered_domain"
            )
            return j.groupBy("brand_id").count()

        return build

    return render(
        "2. Bucketing",
        "Hai bảng lớn join trên `registered_domain` (bảng dim có mỗi domain một dòng). Bảng bucket dùng "
        "`bucket(32, registered_domain)` như `silver.cert_domains` và `gold.domain_history`; bật "
        "`spark.sql.sources.v2.bucketing.enabled` và `spark.sql.iceberg.planning.preserve-data-grouping`.",
        [
            row("không bucket (hai bảng Iceberg không partition)", spark, q("c_p", "d_p"), repeat),
            row(
                "bucket(32, registered_domain) cả hai bảng (storage-partitioned join)",
                spark,
                q("c_b", "d_b"),
                repeat,
            ),
        ],
    )


def exp_pruning(spark, certs_path, repeat):
    create_iceberg(spark, "p_days", certs_path, "PARTITIONED BY (days(cert_ts))", "cert_ts")
    create_iceberg(
        spark, "p_none", certs_path, "", "registered_domain"
    )  # min/max không loại được file
    cond = "cert_ts >= TIMESTAMP'2025-12-13 00:00:00' AND cert_ts < TIMESTAMP'2025-12-14 00:00:00'"

    def q(t):
        return lambda: spark.table(f"local.bench.{t}").where(cond).groupBy("issuer_o").count()

    total = {
        t: spark.sql(f"SELECT count(*) FROM local.bench.{t}.files").first()[0]
        for t in ("p_days", "p_none")
    }
    day_files = spark.sql(
        "SELECT count(*) FROM local.bench.p_days.files WHERE partition.cert_ts_day = DATE'2025-12-13'"
    ).first()[0]
    files = {"p_days": day_files, "p_none": total["p_none"]}  # p_none: file nào cũng chứa ngày đó
    return render(
        "3. Partition pruning",
        "Lọc một ngày trong 14 ngày bằng điều kiện trực tiếp trên `cert_ts` rồi `groupBy(issuer_o).count()`. "
        "Số file đọc: bảng days chỉ đọc file của partition ngày được chọn; bảng không partition sắp theo domain "
        "nên min/max của `cert_ts` không loại được file nào.",
        [
            row(
                f"bảng không partition (đọc {files['p_none']}/{total['p_none']} file)",
                spark,
                q("p_none"),
                repeat,
            ),
            row(
                f"bảng days(cert_ts) (đọc {files['p_days']}/{total['p_days']} file)",
                spark,
                q("p_days"),
                repeat,
            ),
        ],
    )


def exp_cache(spark, certs_path, dim_path, repeat):
    def base():
        certs = spark.read.parquet(certs_path)
        dim = spark.read.parquet(dim_path).hint("merge")
        j = certs.join(dim, "registered_domain")  # bước tốn kém: join + shuffle
        return j.groupBy("registered_domain", "issuer_o").agg(
            F.count("*").alias("n"), F.sum("san_count").alias("s")
        )

    def three(get):
        def run():  # ba action, mỗi action lấy DataFrame từ `get`
            get().groupBy("issuer_o").agg(F.sum("n")).collect()
            get().agg(F.countDistinct("registered_domain")).collect()
            get().where("n > 1").count()

        return run

    # đo bản không cache TRƯỚC: logic plan giống hệt nên Spark sẽ tự dùng cache nếu nó đã tồn tại
    plain = measure(spark, three(base), repeat)
    plain_plan = base()
    cached = base().cache()
    cached.count()  # nạp cache một lần, ngoài phép đo
    rows = [
        ("không cache (tính lại join + groupBy ở mỗi action)", plain, plain_plan),
        (
            "cache() rồi dùng lại ba lần (đã nạp cache)",
            measure(spark, three(lambda: cached), repeat),
            cached,
        ),
    ]
    cached.unpersist()
    return render(
        "4. Caching",
        "Một DataFrame đã join + `groupBy` (domain, CA) được dùng cho ba action liên tiếp, như bước tính đặc "
        "trưng dùng lại bảng đã gộp. Thời gian nạp cache (một lần) không tính trong bảng.",
        rows,
    )


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=3_000_000)
    p.add_argument("--domains", type=int, default=600_000)
    p.add_argument("--repeat", type=int, default=3)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    spark = session(tempfile.mkdtemp(prefix="bench-wh-"))
    certs_path, dim_path = to_parquet(
        spark, tempfile.mkdtemp(prefix="bench-data-"), a.rows, a.domains
    )
    parts = [
        f"Dữ liệu tổng hợp: {a.rows:,} cert, {a.domains:,} domain, 14 ngày; local[2], driver 2g, "
        f"AQE tắt, shuffle.partitions=32, mỗi cấu hình {a.repeat} lần lấy trung vị (sau 1 lần khởi động).\n",
        exp_broadcast(spark, certs_path, dim_path, a.repeat),
        exp_bucketing(spark, certs_path, dim_path, a.repeat),
        exp_pruning(spark, certs_path, a.repeat),
        exp_cache(spark, certs_path, dim_path, a.repeat),
    ]
    with open(a.out, "w", encoding="utf-8") as f:
        f.write("\n".join(parts))
    print("BENCH_DONE", a.out)


if __name__ == "__main__":
    main()
