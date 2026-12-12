"""Chạy trong tiến trình riêng (cần ICEBERG_JAR): DDL, MERGE idempotent, bỏ mx_records."""

import os
import shutil
import tempfile
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from enrichment.ddl import ensure_table
from enrichment.job import merge

wh = tempfile.mkdtemp()
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.jars", os.environ["ICEBERG_JAR"])
    .config(
        "spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    )
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", wh)
    .config("spark.sql.defaultCatalog", "local")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.host", "127.0.0.1")
    .getOrCreate()
)
try:
    ensure_table(spark)
    ensure_table(spark)  # chạy lại không lỗi
    ts = datetime(2026, 12, 12, 8, 0, tzinfo=UTC)
    row = {
        "registered_domain": "abc.example",
        "lookup_ts": ts,
        "a_records": ["198.51.100.7"],
        "aaaa_records": [],
        "ns_records": ["ns1.x.example"],
        "mx_records": ["mail.x.example"],
        "asn": [64500],
        "asn_org": ["EXAMPLE-AS"],
        "country": ["VN"],
        "dns_status": "ok",
    }
    other = {
        **row,
        "registered_domain": "def.example",
        "a_records": [],
        "asn": [],
        "asn_org": [],
        "country": [],
        "dns_status": "nxdomain",
    }
    assert merge(spark, "silver.enrichment", [row, other]) == 2
    merge(spark, "silver.enrichment", [row])  # cùng (domain, lookup_ts): không thêm dòng
    got = spark.table("silver.enrichment")
    assert got.count() == 2, got.count()
    assert "mx_records" not in got.columns  # hợp đồng chưa có cột này nên bị bỏ
    r = got.where("registered_domain = 'abc.example'").collect()[0]
    assert (
        list(r["asn"]) == [64500]
        and r["dns_status"] == "ok"
        and r["lookup_ts"] == ts.replace(tzinfo=r["lookup_ts"].tzinfo)
    )
    later = {**row, "lookup_ts": datetime(2026, 12, 13, 8, 0, tzinfo=UTC)}
    merge(spark, "silver.enrichment", [later])  # lần tra mới: thêm dòng, giữ lịch sử
    assert spark.table("silver.enrichment").count() == 3
    print("ICEBERG_LOCAL_OK")
finally:
    spark.stop()
    shutil.rmtree(wh, ignore_errors=True)
