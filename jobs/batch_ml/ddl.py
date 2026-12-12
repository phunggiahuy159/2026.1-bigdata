# ruff: noqa: E501  (giữ nguyên văn câu lệnh của contract)
"""DDL silver.labels và gold.domain_scores.

Image Spark không kèm thư mục contracts/ nên job tự tạo namespace và bảng khi chưa có. Câu lệnh giữ
trùng khớp contracts/iceberg/*.sql (test kiểm).
"""

from __future__ import annotations

from pyspark.sql import SparkSession

LABELS = """
CREATE TABLE IF NOT EXISTS silver.labels (
  registered_domain STRING    NOT NULL COMMENT 'domain gốc eTLD+1, ASCII punycode',
  label             STRING    NOT NULL COMMENT 'phishing | benign',
  label_source      STRING    NOT NULL COMMENT 'safe_browsing | manual | tranco | official | rule (nhãn luật tự động, nhãn yếu)',
  labeled_ts        TIMESTAMP NOT NULL COMMENT 'UTC',
  confidence        DOUBLE    COMMENT '0..1'
)
USING iceberg
PARTITIONED BY (bucket(32, registered_domain))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""

SCORES = """
CREATE TABLE IF NOT EXISTS gold.domain_scores (
  score_date        DATE      NOT NULL,
  registered_domain STRING    NOT NULL COMMENT 'domain gốc eTLD+1, ASCII punycode',
  score             INT       NOT NULL COMMENT '0..100',
  reasons           ARRAY<STRING> NOT NULL,
  model_version     STRING    NOT NULL,
  scored_ts         TIMESTAMP NOT NULL COMMENT 'UTC'
)
USING iceberg
PARTITIONED BY (score_date)
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""


def ensure_tables(spark: SparkSession) -> None:
    for ns in ("silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    spark.sql(LABELS)
    spark.sql(SCORES)
