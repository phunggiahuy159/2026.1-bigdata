"""Giữ bronze.ct_certs nhỏ: xoá dữ liệu cũ, gộp file nhỏ, expire snapshot, dọn file mồ côi.

Chạy: spark-submit jobs/stream_bronze/maintenance.py [--keep-days 3] [--table bronze.ct_certs]
(ScheduledSparkApplication trong jobs/stream_bronze/k8s/). Mọi bước idempotent.

- Xoá theo ngày: bảng chia theo days(seen_ts) và cutoff là nửa đêm UTC nên Iceberg chỉ xoá metadata
  của cả partition, không viết lại file.
- expire_snapshots luôn giữ ít nhất RETAIN_LAST snapshot gần nhất: chống ghi lặp của stream_bronze
  dựa vào thuộc tính snapshot của các batch gần đây (xem sink.py); expire sạch thì batch chạy lại
  có thể bị ghi trùng.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

UTC = timezone.utc  # noqa: UP017  (image Spark chạy Python 3.10, chưa có datetime.UTC)
RETAIN_LAST = 50
EXPIRE_AFTER = timedelta(hours=2)
ORPHAN_AFTER = timedelta(days=1)  # đủ lâu để không đụng file của batch đang ghi


def cutoff(now: datetime, keep_days: int) -> datetime:
    """Nửa đêm UTC của (hôm nay - keep_days); partition ngày trước mốc này bị xoá."""
    day = now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    return day - timedelta(days=keep_days)


def _ts(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")


def statements(table: str, catalog: str, now: datetime, keep_days: int) -> list[str]:
    """Các câu SQL theo thứ tự chạy. `table` dạng <namespace>.<bảng> trong catalog mặc định."""
    return [
        f"DELETE FROM {table} WHERE seen_ts < TIMESTAMP '{_ts(cutoff(now, keep_days))}'",
        f"CALL {catalog}.system.rewrite_data_files(table => '{table}', "
        "options => map('min-input-files', '20', 'partial-progress.enabled', 'true'))",
        f"CALL {catalog}.system.expire_snapshots(table => '{table}', "
        f"older_than => TIMESTAMP '{_ts(now - EXPIRE_AFTER)}', retain_last => {RETAIN_LAST})",
        f"CALL {catalog}.system.remove_orphan_files(table => '{table}', "
        f"older_than => TIMESTAMP '{_ts(now - ORPHAN_AFTER)}')",
    ]


def size_query(table: str) -> str:
    return (
        "SELECT count(*) AS files, coalesce(sum(file_size_in_bytes), 0) AS bytes, "
        f"coalesce(sum(record_count), 0) AS rows FROM {table}.files"
    )


def report(spark, table: str, label: str) -> None:
    r = spark.sql(size_query(table)).first()
    snaps = spark.sql(f"SELECT count(*) FROM {table}.snapshots").first()[0]
    print(
        f"BRONZE_SIZE {label} table={table} files={r.files} bytes={r.bytes} rows={r.rows} "
        f"snapshots={snaps}",
        flush=True,
    )


def main() -> None:
    from pyspark.sql import SparkSession

    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--table", default="bronze.ct_certs")
    p.add_argument("--catalog", default="lakekeeper")
    p.add_argument("--keep-days", type=int, default=3)
    p.add_argument("--report-only", action="store_true", help="chỉ in dung lượng, không dọn")
    args = p.parse_args()

    spark = SparkSession.builder.appName("bronze_maintenance").getOrCreate()
    report(spark, args.table, "before")
    if not args.report_only:
        for sql in statements(args.table, args.catalog, datetime.now(UTC), args.keep_days):
            print(f"[maintenance] {sql}", flush=True)
            spark.sql(sql).show(truncate=False)
        report(spark, args.table, "after")
    spark.stop()


if __name__ == "__main__":
    main()
