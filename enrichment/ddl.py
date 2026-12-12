# ruff: noqa: E501
"""DDL của silver.enrichment, chép từ contracts/iceberg/silver.enrichment.sql (image Spark không kèm
contracts/); tests/enrichment/test_enrichment.py kiểm hai bản không lệch nhau."""

from pyspark.sql import SparkSession

CREATE_NAMESPACE = "CREATE NAMESPACE IF NOT EXISTS silver"

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS silver.enrichment (
  registered_domain STRING    NOT NULL COMMENT 'domain gốc eTLD+1, ASCII punycode',
  lookup_ts         TIMESTAMP NOT NULL COMMENT 'UTC',
  a_records         ARRAY<STRING> COMMENT 'IPv4',
  aaaa_records      ARRAY<STRING> COMMENT 'IPv6',
  ns_records        ARRAY<STRING> COMMENT 'nameserver, viết thường',
  asn               ARRAY<INT>    COMMENT 'ASN theo từng IP của concat(a_records, aaaa_records), cùng thứ tự; phần tử NULL nếu IP không tra được',
  asn_org           ARRAY<STRING> COMMENT 'như asn: một phần tử cho mỗi IP của concat(a_records, aaaa_records)',
  country           ARRAY<STRING> COMMENT 'mã quốc gia ISO-2, như asn: một phần tử cho mỗi IP của concat(a_records, aaaa_records)',
  dns_status        STRING    COMMENT 'ok, nxdomain, timeout, ...'
)
USING iceberg
PARTITIONED BY (bucket(32, registered_domain))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""


def ensure_table(spark: SparkSession) -> None:
    spark.sql(CREATE_NAMESPACE)
    spark.sql(CREATE_TABLE)
