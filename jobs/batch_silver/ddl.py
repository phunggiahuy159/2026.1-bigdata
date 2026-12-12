# ruff: noqa: E501  (giữ nguyên văn câu lệnh của contract)
"""DDL bảng silver.cert_domains.

Image Spark không kèm thư mục contracts/ nên job tự tạo namespace và bảng khi chưa có. Câu lệnh giữ
trùng khớp contracts/iceberg/silver.cert_domains.sql (test kiểm).
"""

from __future__ import annotations

from pyspark.sql import SparkSession

CREATE_NAMESPACE = "CREATE NAMESPACE IF NOT EXISTS silver"

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS silver.cert_domains (
  cert_key          STRING    NOT NULL COMMENT 'khoá gộp precert/cert: issuer_cn|serial_number, hoặc sha256:<sha256> nếu thiếu serial',
  fqdn              STRING    NOT NULL COMMENT 'tên đầy đủ, viết thường, bỏ "*." đầu, ASCII punycode (xn--...)',
  registered_domain STRING    NOT NULL COMMENT 'domain gốc eTLD+1, ASCII punycode (xn--...), từ scamradar_core',
  subdomain         STRING    COMMENT 'phần trước domain gốc, ASCII punycode, NULL nếu không có',
  tld               STRING    COMMENT 'public suffix, ASCII punycode, ví dụ com, com.vn',
  is_wildcard       BOOLEAN   NOT NULL COMMENT 'tên gốc bắt đầu bằng "*."',
  has_precert       BOOLEAN   NOT NULL,
  has_final_cert    BOOLEAN   NOT NULL,
  cert_sha256s      ARRAY<STRING> NOT NULL COMMENT 'các sha256 đã gộp',
  issuer_o          STRING,
  not_before        TIMESTAMP,
  not_after         TIMESTAMP,
  san_count         INT       NOT NULL COMMENT 'số tên trong chứng chỉ',
  cert_ts           TIMESTAMP NOT NULL COMMENT 'UTC, min(seen_ts) của các bản ghi đã gộp; cột partition ngày',
  last_seen_ts      TIMESTAMP NOT NULL
)
USING iceberg
PARTITIONED BY (days(cert_ts), bucket(32, registered_domain))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd',
  'write.distribution-mode' = 'hash'
)
"""


def ensure_table(spark: SparkSession) -> None:
    spark.sql(CREATE_NAMESPACE)
    spark.sql(CREATE_TABLE)
