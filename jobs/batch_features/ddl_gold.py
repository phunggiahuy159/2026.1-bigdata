# ruff: noqa: E501  (giữ nguyên văn câu lệnh của contract)
"""DDL các bảng gold của P4 (nhúng vì image Spark không kèm contracts/; test so với contract)."""

from __future__ import annotations

from pyspark.sql import SparkSession

CREATE_NAMESPACE = "CREATE NAMESPACE IF NOT EXISTS gold"

DOMAIN_HISTORY = """
CREATE TABLE IF NOT EXISTS gold.domain_history (
  registered_domain STRING    NOT NULL COMMENT 'domain gốc eTLD+1, ASCII punycode',
  history_date      DATE      NOT NULL,
  cert_count        INT       NOT NULL COMMENT 'số chứng chỉ trong ngày',
  fqdn_count        INT       NOT NULL,
  first_seen_ts     TIMESTAMP NOT NULL COMMENT 'lần đầu thấy domain tính đến ngày này',
  last_seen_ts      TIMESTAMP NOT NULL,
  total_cert_count  BIGINT    NOT NULL COMMENT 'cộng dồn đến hết ngày'
)
USING iceberg
PARTITIONED BY (bucket(32, registered_domain))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.distribution-mode' = 'hash'
)
"""

BRAND_DAILY = """
CREATE TABLE IF NOT EXISTS gold.brand_daily (
  day               DATE      NOT NULL COMMENT 'UTC',
  brand_id          STRING    NOT NULL COMMENT 'brand_id trong data/reference/brands.yaml',
  cert_count        BIGINT    NOT NULL,
  domain_count      BIGINT    NOT NULL COMMENT 'số domain gốc khác nhau',
  new_domain_count  BIGINT    NOT NULL COMMENT 'domain lần đầu thấy trong ngày',
  top_tlds          MAP<STRING, BIGINT> COMMENT 'số domain theo TLD',
  top_issuers       MAP<STRING, BIGINT> COMMENT 'số cert theo CA'
)
USING iceberg
PARTITIONED BY (days(day))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""

VN_DAILY = """
CREATE TABLE IF NOT EXISTS gold.vn_daily (
  day               DATE      NOT NULL COMMENT 'UTC',
  issuer_o          STRING    NOT NULL COMMENT 'CA phát hành',
  cert_count        BIGINT    NOT NULL,
  domain_count      BIGINT    NOT NULL,
  ca_share          DOUBLE    NOT NULL COMMENT 'cert_count / tổng cert .vn trong ngày, 0..1'
)
USING iceberg
PARTITIONED BY (days(day))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""

TABLES = {
    "gold.domain_history": DOMAIN_HISTORY,
    "gold.brand_daily": BRAND_DAILY,
    "gold.vn_daily": VN_DAILY,
}


def ensure_tables(spark: SparkSession, tables: list[str] | None = None) -> None:
    spark.sql(CREATE_NAMESPACE)
    for name in tables or TABLES:
        spark.sql(TABLES[name])
