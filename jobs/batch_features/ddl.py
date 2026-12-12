# ruff: noqa: E501  (giữ nguyên văn câu lệnh của contract)
"""DDL bảng silver.domain_features.

Image Spark không kèm thư mục contracts/ nên job tự tạo namespace và bảng khi chưa có. Câu lệnh giữ
trùng khớp contracts/iceberg/silver.domain_features.sql (test kiểm).
"""

from __future__ import annotations

from pyspark.sql import SparkSession

CREATE_NAMESPACE = "CREATE NAMESPACE IF NOT EXISTS silver"

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS silver.domain_features (
  feature_date      DATE      NOT NULL COMMENT 'ngày UTC của đặc trưng',
  registered_domain STRING    NOT NULL COMMENT 'domain gốc eTLD+1, ASCII punycode',
  cert_cnt_1h       INT       COMMENT 'đỉnh số cert của domain trong cửa sổ trượt 1 giờ, tính trong ngày',
  cert_cnt_24h      INT       COMMENT 'số cert trong 24 giờ kết thúc ở cert cuối cùng của ngày',
  cert_cnt_7d       INT       COMMENT 'số cert trong 7 ngày kết thúc ở cert cuối cùng của ngày',
  secs_since_prev_cert BIGINT COMMENT 'giây giữa cert cuối ngày và cert liền trước (lag), NULL nếu không có cert trước trong cửa sổ 7 ngày',
  subdomain_approx_cnt BIGINT COMMENT 'approx_count_distinct subdomain trong ngày',
  max_san_count     INT       COMMENT 'số tên lớn nhất trong một chứng chỉ của ngày',
  brands            ARRAY<STRING> COMMENT 'mọi brand_id (brands.yaml) khớp nhãn domain hoặc subdomain; rỗng nếu không khớp',
  brand_rank        INT       COMMENT 'rank (rank() giảm dần theo cert_cnt_24h) giữa các domain cùng brand_id trong ngày; NULL nếu không có brand',
  tld               STRING    COMMENT 'public suffix, ASCII punycode, ví dụ com, com.vn',
  issuer_o          STRING    COMMENT 'CA của cert cuối cùng trong ngày',
  first_seen_date   DATE      COMMENT 'ngày cert đầu tiên của domain trong cửa sổ đọc (v1: chưa có gold.domain_history, sẽ thay bằng lịch sử đầy đủ)',
  max_label_count   INT       COMMENT 'số nhãn lớn nhất của một FQDN trong ngày, ví dụ www.a.com là 3',
  validity_days     INT       COMMENT 'hiệu lực dài nhất (not_after - not_before) của cert trong ngày, theo ngày',
  seen_age_days     INT       COMMENT 'số ngày từ first_seen_date đến feature_date: tuổi domain theo CT, tối đa 6 ở v1',
  label_length      INT       COMMENT 'độ dài nhãn đăng ký (nhãn ngay trước suffix), dạng Unicode',
  hyphen_count      INT       COMMENT 'số dấu gạch ngang trong nhãn đăng ký',
  digit_ratio       DOUBLE    COMMENT 'tỉ lệ chữ số trong nhãn đăng ký, 0..1',
  label_entropy     DOUBLE    COMMENT 'entropy Shannon (bit/ký tự) của nhãn đăng ký bỏ dấu gạch',
  is_idn            BOOLEAN   COMMENT 'có nhãn punycode (xn--)',
  has_confusables   BOOLEAN   COMMENT 'nhãn có ký tự dễ nhầm với chữ khác (số giả chữ, Cyrillic...)',
  risky_tld         BOOLEAN   COMMENT 'TLD nằm trong danh sách rủi ro của scamradar_core',
  keyword_hits      ARRAY<STRING> COMMENT 'từ khoá lừa đảo (login, xacthuc, ...) trong nhãn hoặc subdomain',
  brand_id          STRING    COMMENT 'brand khớp chính: nhãn đăng ký trước, rồi subdomain; với domain chính chủ là brand sở hữu',
  brand_match_kind  STRING    COMMENT 'exact | homoglyph | fuzzy; NULL nếu không khớp hoặc là domain chính chủ',
  brand_distance    INT       COMMENT 'khoảng cách chỉnh sửa khi brand_match_kind = fuzzy, NULL nếu khác',
  is_official_domain BOOLEAN  COMMENT 'domain nằm trong official_domains hoặc other_domains của brands.yaml (không bao giờ là domain mạo danh)'
)
USING iceberg
PARTITIONED BY (feature_date)
TBLPROPERTIES (
  'format-version' = '2',
  'write.parquet.compression-codec' = 'zstd'
)
"""


def ensure_table(spark: SparkSession) -> None:
    spark.sql(CREATE_NAMESPACE)
    spark.sql(CREATE_TABLE)
