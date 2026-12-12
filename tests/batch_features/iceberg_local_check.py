"""Kiểm tích hợp batch_silver -> batch_features với Iceberg thật trên catalog Hadoop cục bộ.

Chạy qua test_iceberg_local.py khi đặt ICEBERG_JAR (iceberg-spark-runtime 3.5_2.12 1.10.1), hoặc:
    ICEBERG_JAR=/đường/dẫn/iceberg-spark-runtime-3.5_2.12-1.10.1.jar \
        PYTHONPATH=.:libs python tests/batch_features/iceberg_local_check.py
Kiểm: bảng tạo bằng DDL của job, ghi bằng overwritePartitions, chạy lại một ngày không nhân đôi
dòng, chạy cả khoảng bằng từng ngày cho cùng kết quả, ngày khác không bị đụng tới.
"""

import os
import sys
import tempfile
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from jobs.batch_features.job import FEATURES_TABLE
from jobs.batch_features.job import run_iceberg as run_features
from jobs.batch_silver.job import read_bronze_json
from jobs.batch_silver.job import run_iceberg as run_silver
from jobs.batch_silver.normalize import default_normalizer
from jobs.stream_bronze.ddl import ensure_table as ensure_bronze

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "bronze_ct_certs.jsonl"
D0, D1, D2, D3 = (date(2026, 10, d) for d in (20, 21, 22, 23))


def snapshot(spark, day=None):
    df = spark.table(FEATURES_TABLE)
    if day:
        df = df.where(f"feature_date = DATE'{day}'")
    return sorted(
        (str(r.feature_date), r.registered_domain, r.cert_cnt_24h, r.cert_cnt_7d, r.brand_id)
        for r in df.collect()
    )


def main() -> None:
    warehouse = tempfile.mkdtemp(prefix="iceberg-wh-")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("iceberg_local_check_features")
        .config("spark.jars", os.environ["ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", warehouse)
        .config("spark.sql.defaultCatalog", "local")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    ensure_bronze(spark)
    read_bronze_json(spark, str(FIXTURE)).writeTo("bronze.ct_certs").append()
    norm = default_normalizer()
    for day in (D0, D1, D2, D3):
        run_silver(spark, day, day, norm)

    run_features(spark, D0, D3)  # bốn ngày, mỗi ngày một lần ghi
    whole = snapshot(spark)
    assert whole, "không có đặc trưng nào"
    assert len(whole) == len({(d, dom) for d, dom, *_ in whole}), "trùng hạt (ngày, domain)"

    run_features(spark, D1, D1)  # chạy lại một ngày: không nhân đôi, ngày khác không đổi
    assert snapshot(spark) == whole, "chạy lại làm đổi kết quả"

    spark.sql(f"DELETE FROM {FEATURES_TABLE}")
    for day in (D3, D0, D2, D1):  # thứ tự khác, từng ngày
        run_features(spark, day, day)
    assert snapshot(spark) == whole, "chạy từng ngày khác chạy cả khoảng"

    parts = spark.sql(f"SELECT count(*) FROM {FEATURES_TABLE}.partitions").first()[0]
    per_day = {d: sum(1 for x in whole if x[0] == str(d)) for d in (D0, D1, D2, D3)}
    print(f"ICEBERG_LOCAL_OK rows={len(whole)} partitions={parts} rows_per_day={per_day}")
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
