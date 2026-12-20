"""Bảng gold của P4 từ silver: gold.domain_history, gold.brand_daily, gold.vn_daily, kèm pivot.

Mỗi hàm nhận và trả DataFrame cho đúng một ngày UTC `D`, để test bằng SparkSession local.
  * `domain_history_rows`: MERGE theo (registered_domain, history_date); chạy lại cùng ngày ra cùng
    kết quả vì cộng dồn tính từ các ngày TRƯỚC `D` trong bảng, không từ chính dòng của `D`.
  * `brand_daily_rows`, `vn_daily_rows`: ghi bằng overwritePartitions() theo days(day).
  * `brand_pivot` / `unpivot_counts`: pivot thương hiệu x TLD (hoặc x CA) cho báo cáo và dashboard.
  * `brand_tld_pivot_rows`: gọi `brand_pivot` với danh sách TLD cố định, ghi gold.brand_tld_pivot
    bằng overwritePartitions() theo days(day).
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from jobs.batch_features.transforms import day_bounds

HISTORY_COLUMNS = [
    "registered_domain", "history_date", "cert_count", "fqdn_count", "first_seen_ts",
    "last_seen_ts", "total_cert_count",
]  # fmt: skip


def domain_history_rows(cert_domains: DataFrame, history: DataFrame, day: date) -> DataFrame:
    """Dòng gold.domain_history của ngày `day`.

    `history` là bảng gold.domain_history hiện có; chỉ dùng các dòng có history_date < day.
    """
    lo, hi = day_bounds(day)
    today = (
        cert_domains.where((F.col("cert_ts") >= F.lit(lo)) & (F.col("cert_ts") < F.lit(hi)))
        .groupBy("registered_domain")
        .agg(
            F.countDistinct("cert_key").cast("int").alias("cert_count"),
            F.countDistinct("fqdn").cast("int").alias("fqdn_count"),
            F.min("cert_ts").alias("day_first_ts"),
            F.max("last_seen_ts").alias("day_last_ts"),
        )
    )
    before = (
        history.where(F.col("history_date") < F.lit(day))
        .groupBy("registered_domain")
        .agg(
            F.sum("cert_count").alias("prev_certs"),
            F.min("first_seen_ts").alias("prev_first_ts"),
        )
    )
    return (
        today.join(before, "registered_domain", "left")
        .select(
            "registered_domain",
            F.lit(day).cast("date").alias("history_date"),
            "cert_count",
            "fqdn_count",
            F.least("prev_first_ts", "day_first_ts").alias("first_seen_ts"),
            F.col("day_last_ts").alias("last_seen_ts"),
            (F.coalesce("prev_certs", F.lit(0)) + F.col("cert_count"))
            .cast("long")
            .alias("total_cert_count"),
        )
        .select(*HISTORY_COLUMNS)
    )


def _impersonating(features: DataFrame) -> DataFrame:
    """Domain có brand khớp và không phải domain chính chủ."""
    return features.where(F.col("brand_id").isNotNull() & ~F.col("is_official_domain"))


def brand_daily_rows(features: DataFrame, history_day: DataFrame, day: date) -> DataFrame:
    """gold.brand_daily: mỗi (day, brand_id) cho domain mạo danh của ngày `day`.

    `features` là silver.domain_features của ngày đó, `history_day` là dòng gold.domain_history
    của ngày đó; hai bảng cùng bucket(32, registered_domain) nên join không cần shuffle khi
    Iceberg storage-partitioned join bật.
    """
    h = history_day.select("registered_domain", "cert_count", "first_seen_ts")
    j = _impersonating(features).join(h, "registered_domain")
    j = j.withColumn("is_new", F.to_date("first_seen_ts") == F.lit(day).cast("date"))
    per_tld = j.groupBy("brand_id", "tld").agg(F.count("*").alias("n"))
    per_ca = j.groupBy("brand_id", "issuer_o").agg(F.sum("cert_count").alias("n"))
    tlds = per_tld.groupBy("brand_id").agg(
        F.map_from_entries(F.collect_list(F.struct("tld", F.col("n").cast("long")))).alias(
            "top_tlds"
        )
    )
    cas = (
        per_ca.where(F.col("issuer_o").isNotNull())
        .groupBy("brand_id")
        .agg(
            F.map_from_entries(F.collect_list(F.struct("issuer_o", F.col("n").cast("long")))).alias(
                "top_issuers"
            )
        )
    )
    total = j.groupBy("brand_id").agg(
        F.sum("cert_count").cast("long").alias("cert_count"),
        F.count("*").cast("long").alias("domain_count"),
        F.sum(F.col("is_new").cast("int")).cast("long").alias("new_domain_count"),
    )
    return total.join(tlds, "brand_id", "left").join(cas, "brand_id", "left").select(
        F.lit(day).cast("date").alias("day"),
        "brand_id", "cert_count", "domain_count", "new_domain_count", "top_tlds", "top_issuers",
    )  # fmt: skip


def vn_daily_rows(features: DataFrame, history_day: DataFrame, day: date) -> DataFrame:
    """gold.vn_daily: domain .vn theo CA phát hành, kèm tỉ lệ trên tổng cert .vn của ngày."""
    h = history_day.select("registered_domain", "cert_count")
    vn = features.where(F.col("tld").rlike(r"(^|\.)vn$") & F.col("issuer_o").isNotNull()).join(
        h, "registered_domain"
    )
    by_ca = vn.groupBy("issuer_o").agg(
        F.sum("cert_count").cast("long").alias("cert_count"),
        F.count("*").cast("long").alias("domain_count"),
    )
    w = Window.partitionBy()  # một cửa sổ cho cả ngày: số dòng là số CA nên rất nhỏ
    return by_ca.select(
        F.lit(day).cast("date").alias("day"),
        "issuer_o",
        "cert_count",
        "domain_count",
        (F.col("cert_count") / F.sum("cert_count").over(w)).alias("ca_share"),
    )


# TLD cố định cho gold.brand_tld_pivot: truyền vào pivot() để Spark khỏi chạy thêm một job lấy
# distinct và để cột ổn định giữa các ngày. Là danh sách TLD hay gặp của domain đăng ký rẻ/mạo danh
# (chọn tay, chưa đo trên dữ liệu thật); TLD khác gom vào cột "other".
PIVOT_TLDS = ["com", "net", "org", "info", "xyz", "top", "online", "site", "shop", "vn", "com.vn"]
OTHER = "other"


def pivot_column(tld: str) -> str:
    """Tên cột của một TLD trong gold.brand_tld_pivot: 'com.vn' -> 'tld_com_vn'."""
    return "tld_" + tld.replace(".", "_")


PIVOT_COLUMNS = [pivot_column(t) for t in [*PIVOT_TLDS, OTHER]]


def brand_pivot(features: DataFrame, by: str = "tld", values: list[str] | None = None) -> DataFrame:
    """Pivot số domain mạo danh: một dòng cho mỗi brand_id, một cột cho mỗi giá trị của `by`.

    `by` là "tld" hoặc "issuer_o". Truyền `values` để Spark không phải chạy thêm một job lấy
    danh sách giá trị riêng biệt (và để thứ tự cột ổn định).
    """
    g = _impersonating(features).groupBy("brand_id")
    return (g.pivot(by, values) if values else g.pivot(by)).count().na.fill(0)


def unpivot_counts(wide: DataFrame, id_col: str = "brand_id", name: str = "category") -> DataFrame:
    """Ngược lại của pivot: (brand_id, category, domain_count), bỏ ô 0, cho biểu đồ dashboard."""
    cols = [c for c in wide.columns if c != id_col]
    return wide.unpivot(id_col, cols, name, "domain_count").where(F.col("domain_count") > 0)


def brand_tld_pivot_rows(features: DataFrame, day: date) -> DataFrame:
    """gold.brand_tld_pivot: mỗi (day, brand_id) một dòng, mỗi TLD trong PIVOT_TLDS một cột đếm.

    Gọi `brand_pivot(by="tld", values=...)` với giá trị cố định nên không tốn job lấy distinct.
    TLD ngoài danh sách được gom vào `tld_other`. Bảng rất nhỏ (số brand x 12 cột).
    """
    known = F.col("tld").isin(PIVOT_TLDS)
    bucketed = features.withColumn("tld", F.when(known, F.col("tld")).otherwise(F.lit(OTHER)))
    wide = brand_pivot(bucketed, "tld", [*PIVOT_TLDS, OTHER])
    return wide.select(
        F.lit(day).cast("date").alias("day"),
        "brand_id",
        *[F.col(f"`{t}`").cast("long").alias(pivot_column(t)) for t in [*PIVOT_TLDS, OTHER]],
    )
