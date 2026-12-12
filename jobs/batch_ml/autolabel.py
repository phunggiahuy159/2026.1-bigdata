"""Gán nhãn tự động theo luật (labeling/RULES.md) từ silver.domain_features -> silver.labels.

Nhãn luật là nhãn yếu: dùng chính các đặc trưng mà mô hình cũng thấy, nên chỉ số trên nhãn này
phản ánh mức mô hình bắt chước luật, không phải độ chính xác với thế giới thật. Nhãn Safe Browsing
và nhãn tay (cao hơn trong thứ tự ưu tiên) sẽ thay thế khi có.

Luật (viết bằng biểu thức cột, không UDF, chạy phân tán):
- `official`  : is_official_domain -> benign, độ tin cậy 1.0.
- `rule` phishing: khớp thương hiệu (không phải domain chính chủ) cộng ít nhất một tín hiệu phụ
  (TLD rủi ro, từ khoá lừa đảo, ký tự dễ nhầm) -> phishing, 0.8 (0.9 nếu có từ hai tín hiệu phụ).
- `rule` benign: không thương hiệu, không từ khoá, TLD thường, không IDN/confusable, cấu trúc đơn
  giản -> benign, 0.6.
Còn lại không gán (như `suspicious`/`skip` trong RULES.md).
"""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

LABEL_COLUMNS = ["registered_domain", "label", "label_source", "labeled_ts", "confidence"]
# manual hơn official hơn safe_browsing hơn rule hơn tranco (RULES.md, thêm `rule` cho nhãn luật)
SOURCE_PRIORITY = ["manual", "official", "safe_browsing", "rule", "tranco"]


def rule_labels(features: DataFrame, now: datetime) -> DataFrame:
    """Một dòng nhãn cho mỗi domain (bản có nhãn mạnh nhất qua các ngày), cột như silver.labels."""
    signals = (
        F.col("risky_tld").cast("int")
        + (F.size(F.coalesce("keyword_hits", F.array())) > 0).cast("int")
        + F.col("has_confusables").cast("int")
    )
    matched = F.col("brand_id").isNotNull() & F.col("brand_match_kind").isNotNull()
    is_official = F.coalesce(F.col("is_official_domain"), F.lit(False))
    plain = (
        F.col("brand_id").isNull()
        & (signals == 0)
        & ~F.coalesce(F.col("is_idn"), F.lit(False))
        & (F.coalesce("hyphen_count", F.lit(0)) <= 1)
        & (F.coalesce("label_entropy", F.lit(0.0)) < 3.5)
    )
    label = (
        F.when(is_official, "benign")
        .when(matched & (signals >= 1), "phishing")
        .when(plain, "benign")
    )
    source = F.when(is_official, "official").otherwise("rule")
    confidence = (
        F.when(is_official, 1.0)
        .when(matched & (signals >= 2), 0.9)
        .when(matched & (signals >= 1), 0.8)
        .otherwise(0.6)
    )
    scored = features.select(
        "registered_domain",
        label.alias("label"),
        source.alias("label_source"),
        F.lit(now).cast("timestamp").alias("labeled_ts"),
        confidence.alias("confidence"),
    ).where(F.col("label").isNotNull())
    # cùng domain qua nhiều ngày: ưu tiên phishing, rồi tin cậy cao
    w = Window.partitionBy("registered_domain", "label_source").orderBy(
        (F.col("label") == "phishing").desc(), F.col("confidence").desc()
    )
    return scored.withColumn("_r", F.row_number().over(w)).where("_r = 1").select(*LABEL_COLUMNS)


def pick_best_label(labels: DataFrame) -> DataFrame:
    """silver.labels có thể có nhiều dòng/domain (mỗi nguồn một dòng): giữ nguồn ưu tiên nhất."""
    rank = F.lit(len(SOURCE_PRIORITY))
    for i, src in reversed(list(enumerate(SOURCE_PRIORITY))):
        rank = F.when(F.col("label_source") == src, F.lit(i)).otherwise(rank)
    w = Window.partitionBy("registered_domain").orderBy(rank.asc(), F.col("labeled_ts").desc())
    return labels.withColumn("_r", F.row_number().over(w)).where("_r = 1").drop("_r")
