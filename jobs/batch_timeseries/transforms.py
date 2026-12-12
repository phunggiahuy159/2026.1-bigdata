"""Số cảnh báo theo thương hiệu theo giờ và phát hiện đột biến đơn giản (z-score trượt).

Giờ trống được điền 0 để cửa sổ trượt là cửa sổ thời gian thật, không phải "N dòng gần nhất".
Cửa sổ chỉ gồm các giờ TRƯỚC giờ đang xét, nên đột biến không tự làm tăng baseline của chính nó.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MIN_HISTORY_HOURS = 6  # ít hơn thế thì chưa đủ lịch sử để kết luận
OUTPUT_COLUMNS = [
    "hour_ts", "brand_id", "alert_count", "baseline_mean", "baseline_std", "z_score", "is_spike",
]  # fmt: skip


def aggregate_hourly(alerts: DataFrame) -> DataFrame:
    """alerts(brand_id, alert_ts ms) -> (brand_id, hour_ts, alert_count), giờ có cảnh báo."""
    return (
        alerts.where(F.col("brand_id").isNotNull())
        .withColumn("hour_ts", F.date_trunc("hour", (F.col("alert_ts") / 1000).cast("timestamp")))
        .groupBy("brand_id", "hour_ts")
        .agg(F.count("*").alias("alert_count"))
    )


def densify(hourly: DataFrame) -> DataFrame:
    """Điền giờ trống bằng 0 giữa giờ đầu và giờ cuối của từng thương hiệu."""
    span = hourly.groupBy("brand_id").agg(
        F.min("hour_ts").alias("lo"), F.max("hour_ts").alias("hi")
    )
    grid = span.select(
        "brand_id",
        F.explode(F.sequence("lo", "hi", F.expr("interval 1 hour"))).alias("hour_ts"),
    )
    return (
        grid.join(hourly, ["brand_id", "hour_ts"], "left")
        .withColumn("alert_count", F.coalesce("alert_count", F.lit(0)).cast("long"))
        .select("brand_id", "hour_ts", "alert_count")
    )


def hourly_counts(alerts: DataFrame) -> DataFrame:
    return densify(aggregate_hourly(alerts))


def flag_spikes(
    hourly: DataFrame, window_hours: int = 24, z: float = 3.0, min_count: int = 5
) -> DataFrame:
    """Thêm baseline_mean/std (các giờ trước trong cửa sổ), z_score và is_spike."""
    w = Window.partitionBy("brand_id").orderBy("hour_ts").rowsBetween(-window_hours, -1)
    hist = F.count("alert_count").over(w)
    enough = F.col("_n") >= MIN_HISTORY_HOURS
    out = (
        hourly.withColumn("_n", hist)
        .withColumn("baseline_mean", F.when(enough, F.avg("alert_count").over(w)))
        .withColumn("baseline_std", F.when(enough, F.stddev_pop("alert_count").over(w)))
    )
    out = out.withColumn(
        "z_score",
        (F.col("alert_count") - F.col("baseline_mean"))
        / F.greatest(F.col("baseline_std"), F.lit(1.0)),
    )
    spike = F.coalesce((F.col("z_score") >= z) & (F.col("alert_count") >= min_count), F.lit(False))
    return out.withColumn("is_spike", spike).select(*OUTPUT_COLUMNS)
