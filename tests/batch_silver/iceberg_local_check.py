"""Kiểm tích hợp với Iceberg thật trên catalog Hadoop cục bộ (không cần cụm).

Chạy qua tests/batch_silver/test_iceberg_local.py khi đặt ICEBERG_JAR (iceberg-spark-runtime
3.5_2.12 1.10.1, cùng bản với docker/spark/jars.txt), hoặc trực tiếp:
    ICEBERG_JAR=/đường/dẫn/iceberg-spark-runtime-3.5_2.12-1.10.1.jar \
        PYTHONPATH=.:libs python tests/batch_silver/iceberg_local_check.py
Bảng bronze tạo bằng DDL của stream_bronze, silver bằng ensure_table của batch_silver; chạy job từng
ngày và từng khoảng giờ, kiểm kết quả bằng chạy một lần và chạy lại không đổi.
"""

import os
import sys
import tempfile
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from jobs.batch_silver.job import SILVER_TABLE, read_bronze_json, run_iceberg
from jobs.batch_silver.normalize import default_normalizer
from jobs.batch_silver.transforms import build_cert_domains
from jobs.stream_bronze.ddl import ensure_table as ensure_bronze

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "bronze_ct_certs.jsonl"
DAYS = [date(2026, 10, d) for d in (20, 21, 22, 23)]


def keyed(df):
    return {(r.cert_key, r.fqdn): r.asDict() for r in df.collect()}


def main() -> None:
    warehouse = tempfile.mkdtemp(prefix="iceberg-wh-")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("iceberg_local_check")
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
    reference = keyed(build_cert_domains(spark.table("bronze.ct_certs"), norm, DAYS[0], DAYS[-1]))

    for day in DAYS:
        run_iceberg(spark, day, day, norm)
    first = keyed(spark.table(SILVER_TABLE))
    assert first == reference, "chạy từng ngày khác chạy một lần"

    for day in (*DAYS, DAYS[1]):  # chạy lại mọi ngày, rồi một ngày nữa
        run_iceberg(spark, day, day, norm)
    assert keyed(spark.table(SILVER_TABLE)) == reference, "chạy lại làm đổi kết quả"

    # chia ngày theo giờ trên bảng mới, không đổi kết quả
    spark.sql(f"DELETE FROM {SILVER_TABLE}")
    for day in DAYS:
        for hours in ((0, 9), (9, 24)):
            run_iceberg(spark, day, day, norm, hours)
    assert keyed(spark.table(SILVER_TABLE)) == reference, "chạy theo khoảng giờ khác chạy cả ngày"

    spec = spark.sql(f"SELECT partition FROM {SILVER_TABLE}.partitions").first()[0]
    parts = spark.sql(f"SELECT count(*) FROM {SILVER_TABLE}.partitions").first()[0]
    print(f"ICEBERG_LOCAL_OK rows={len(reference)} partitions={parts} sample_partition={spec}")
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
