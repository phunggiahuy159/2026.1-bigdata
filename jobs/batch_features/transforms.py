"""silver.cert_domains -> silver.domain_features cho một ngày UTC `D` (mỗi bước: DataFrame vào/ra).

Đọc cert_ts trong [D - 6 ngày, D + 1 ngày): cửa sổ trượt 7 ngày cần 6 ngày trước. Các kỹ thuật:
  * cửa sổ (window): `count` theo `rangeBetween` 1 giờ / 24 giờ / 7 ngày, `lag` giữa hai lần cấp,
    `min` không biên để lấy ngày đầu thấy domain, `rank` theo thương hiệu;
  * tổng hợp tuỳ biến: `approx_count_distinct` subdomain, `collect_set` subdomain đưa vào UDF,
    `max_by` lấy giá trị ở cert cuối ngày;
  * UDF Python (`analyze_udf`) gọi scamradar_core để lấy đặc trưng từ vựng và thương hiệu.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

UTC = timezone.utc  # noqa: UP017  (image Spark chạy Python 3.10, chưa có datetime.UTC)
HISTORY_DAYS = 6  # cert_cnt_7d: ngày D và 6 ngày trước
H1, H24, D7 = 3600, 24 * 3600, 7 * 24 * 3600

FEATURE_SCHEMA = StructType(
    [
        StructField("label_length", IntegerType()),
        StructField("hyphen_count", IntegerType()),
        StructField("digit_ratio", DoubleType()),
        StructField("label_entropy", DoubleType()),
        StructField("is_idn", BooleanType()),
        StructField("has_confusables", BooleanType()),
        StructField("risky_tld", BooleanType()),
        StructField("keyword_hits", ArrayType(StringType())),
        StructField("brands", ArrayType(StringType())),
        StructField("brand_id", StringType()),
        StructField("brand_match_kind", StringType()),
        StructField("brand_distance", IntegerType()),
        StructField("is_official_domain", BooleanType()),
    ]
)


def analyze_udf():
    """UDF bọc analyze(registered_domain, subdomains); import trễ để worker nạp scamradar_core."""

    def run(registered, subdomains):
        from jobs.batch_features.analyze import analyze

        return analyze(registered, subdomains)

    return F.udf(run, FEATURE_SCHEMA)


def day_bounds(day: date) -> tuple[datetime, datetime]:
    lo = datetime.combine(day, time.min, tzinfo=UTC)
    return lo, lo + timedelta(days=1)


def read_range(cert_domains: DataFrame, day: date) -> DataFrame:
    """Lọc thẳng trên cert_ts (partition days(cert_ts)) để Iceberg cắt partition."""
    lo, hi = day_bounds(day)
    lo = lo - timedelta(days=HISTORY_DAYS)
    return cert_domains.where((F.col("cert_ts") >= F.lit(lo)) & (F.col("cert_ts") < F.lit(hi)))


def per_cert(df: DataFrame) -> DataFrame:
    """Gộp các FQDN của cùng một chứng chỉ trong cùng domain gốc: một dòng cho (domain, cert)."""
    return df.groupBy("registered_domain", "cert_key").agg(
        F.min("cert_ts").alias("cert_ts"),
        F.max("san_count").alias("san_count"),
        F.max_by("issuer_o", "last_seen_ts").alias("issuer_o"),
        F.min("tld").alias("tld"),
        F.max("not_after").alias("not_after"),
        F.min("not_before").alias("not_before"),
        F.max(F.size(F.split("fqdn", r"\."))).alias("label_count"),
        F.collect_set("subdomain").alias("subdomains"),
    )


def add_windows(certs: DataFrame) -> DataFrame:
    """Đếm cert trong 1 giờ / 24 giờ / 7 ngày kết thúc ở mỗi cert, và lag giữa hai lần cấp."""
    ts = F.col("cert_ts").cast("long")
    base = Window.partitionBy("registered_domain").orderBy(ts, "cert_key")
    by_time = Window.partitionBy("registered_domain").orderBy(ts)

    def trailing(seconds: int):
        return F.count("*").over(by_time.rangeBetween(-seconds, 0))

    return certs.select(
        "*",
        trailing(H1).alias("c1h"),
        trailing(H24).alias("c24h"),
        trailing(D7).alias("c7d"),
        (ts - F.lag(ts).over(base)).alias("gap_secs"),
        F.min("cert_ts")
        .over(base.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))
        .alias("first_cert_ts"),
    )


def daily_features(windowed: DataFrame, day: date) -> DataFrame:
    """Chỉ giữ cert của ngày D, gom về một dòng cho mỗi domain gốc."""
    lo, hi = day_bounds(day)
    today = windowed.where((F.col("cert_ts") >= F.lit(lo)) & (F.col("cert_ts") < F.lit(hi)))
    sub = F.explode_outer("subdomains").alias("subdomain")
    sub_cnt = (
        today.select("registered_domain", sub)
        .groupBy("registered_domain")
        .agg(F.approx_count_distinct("subdomain").alias("subdomain_approx_cnt"))
    )
    agg = today.groupBy("registered_domain").agg(
        F.max("c1h").cast("int").alias("cert_cnt_1h"),
        F.max_by("c24h", "cert_ts").cast("int").alias("cert_cnt_24h"),
        F.max_by("c7d", "cert_ts").cast("int").alias("cert_cnt_7d"),
        F.max_by("gap_secs", "cert_ts").alias("secs_since_prev_cert"),
        F.max("san_count").cast("int").alias("max_san_count"),
        F.max_by("issuer_o", "cert_ts").alias("issuer_o"),
        F.min("tld").alias("tld"),
        F.max("label_count").cast("int").alias("max_label_count"),
        F.max(F.datediff("not_after", "not_before")).cast("int").alias("validity_days"),
        F.min("first_cert_ts").alias("first_cert_ts"),
        F.array_distinct(F.flatten(F.collect_list("subdomains"))).alias("subdomains"),
    )
    return agg.join(sub_cnt, "registered_domain", "left")


def add_lexical_and_brand(df: DataFrame, udf=None) -> DataFrame:
    """Thêm đặc trưng từ vựng và thương hiệu bằng UDF; gọi một lần cho mỗi domain gốc trong ngày."""
    udf = udf or analyze_udf()
    return (
        df.withColumn("_f", udf("registered_domain", "subdomains"))
        .select("*", "_f.*")
        .drop("_f", "subdomains")
    )


def add_brand_rank(df: DataFrame) -> DataFrame:
    """rank() giảm dần theo cert_cnt_24h giữa các domain cùng brand_id; NULL nếu không có brand."""
    w = Window.partitionBy("brand_id").orderBy(F.col("cert_cnt_24h").desc())
    return df.withColumn(
        "brand_rank",
        F.when(F.col("brand_id").isNotNull(), F.rank().over(w)).cast("int"),
    )


OUTPUT_COLUMNS = [
    "feature_date", "registered_domain", "cert_cnt_1h", "cert_cnt_24h", "cert_cnt_7d",
    "secs_since_prev_cert", "subdomain_approx_cnt", "max_san_count", "brands", "brand_rank",
    "tld", "issuer_o", "first_seen_date", "max_label_count", "validity_days", "seen_age_days",
    "label_length", "hyphen_count", "digit_ratio", "label_entropy", "is_idn", "has_confusables",
    "risky_tld", "keyword_hits", "brand_id", "brand_match_kind", "brand_distance",
    "is_official_domain",
]  # fmt: skip


def build_domain_features(cert_domains: DataFrame, day: date, udf=None) -> DataFrame:
    """silver.cert_domains -> dòng silver.domain_features của ngày `day` (thứ tự cột như DDL)."""
    certs = per_cert(read_range(cert_domains, day))
    daily = daily_features(add_windows(certs), day)
    out = add_lexical_and_brand(daily, udf)
    out = add_brand_rank(out)
    first_seen = F.to_date("first_cert_ts")
    return (
        out.withColumn("feature_date", F.lit(day).cast("date"))
        .withColumn("first_seen_date", first_seen)
        .withColumn("seen_age_days", F.datediff("feature_date", "first_seen_date"))
        .select(*OUTPUT_COLUMNS)
    )
