# ruff: noqa: E501  (giữ nguyên văn câu lệnh của contract)
"""DDL gold.alert_hourly (trùng khớp contracts/iceberg/gold.alert_hourly.sql, test kiểm)."""

from __future__ import annotations

from pyspark.sql import SparkSession

TABLE = """
CREATE TABLE IF NOT EXISTS gold.alert_hourly (
  hour_ts     TIMESTAMP NOT NULL COMMENT 'đầu giờ UTC',
  brand_id    STRING    NOT NULL COMMENT 'brand_id trong data/reference/brands.yaml',
  alert_count BIGINT    NOT NULL,
  baseline_mean DOUBLE  COMMENT 'trung bình của các giờ trước trong cửa sổ trượt, NULL khi chưa đủ lịch sử',
  baseline_std  DOUBLE  COMMENT 'độ lệch chuẩn của cùng cửa sổ',
  z_score     DOUBLE    COMMENT '(alert_count - baseline_mean) / max(baseline_std, 1)',
  is_spike    BOOLEAN   NOT NULL COMMENT 'z_score >= ngưỡng và alert_count >= tối thiểu'
)
USING iceberg
PARTITIONED BY (days(hour_ts))
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""


def ensure_table(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS gold")
    spark.sql(TABLE)
