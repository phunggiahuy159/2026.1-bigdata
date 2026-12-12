# ruff: noqa: E501  (giữ nguyên văn câu lệnh của contract)
"""DDL gold.campaigns (nhúng vì image Spark không kèm contracts/; test so với contract)."""

from __future__ import annotations

from pyspark.sql import SparkSession

CREATE_NAMESPACE = "CREATE NAMESPACE IF NOT EXISTS gold"

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS gold.campaigns (
  run_date          DATE      NOT NULL COMMENT 'ngày chạy job (UTC)',
  campaign_id       STRING    NOT NULL COMMENT 'ổn định giữa các lần chạy: hash của domain nhỏ nhất trong thành phần',
  domain_count      INT       NOT NULL,
  domains           ARRAY<STRING> NOT NULL COMMENT 'registered_domain thuộc chiến dịch',
  brands            ARRAY<STRING> COMMENT 'brand_id bị mạo danh',
  shared_ips        ARRAY<STRING>,
  shared_nameservers ARRAY<STRING>,
  asns              ARRAY<BIGINT> COMMENT 'ASN 32-bit không dấu có thể vượt INT',
  hub_node          STRING    COMMENT 'hạ tầng trung tâm theo PageRank',
  hub_rank          DOUBLE,
  first_seen_ts     TIMESTAMP COMMENT 'UTC',
  last_seen_ts      TIMESTAMP
)
USING iceberg
PARTITIONED BY (run_date)
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""


def ensure_table(spark: SparkSession) -> None:
    spark.sql(CREATE_NAMESPACE)
    spark.sql(CREATE_TABLE)
