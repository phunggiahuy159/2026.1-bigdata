"""Điểm vào: spark-submit jobs/stream_detect/job.py (cấu hình qua biến môi trường).

Hai truy vấn streaming từ cùng ct.raw, mỗi truy vấn một checkpoint riêng dưới CHECKPOINT_BASE:
  alerts  (output mode update, qua applyInPandasWithState): chỉ domain mới hoặc điểm tăng -> Kafka
          alerts.v1 + MongoDB + Redis top:suspicious:1h. foreachBatch idempotent.
  counts  (output mode update, agg theo thương hiệu x phút): Redis cnt:{brand}:{minute}. Update vì
          chỉ cần ghi các cặp có thay đổi; append sẽ chờ hết watermark, complete ghi lại tất cả.
Biến môi trường:
  KAFKA_BOOTSTRAP     mặc định bigd-kafka-kafka-bootstrap.kafka.svc:9092
  KAFKA_TOPIC         mặc định ct.raw;  ALERTS_TOPIC mặc định alerts.v1
  MONGODB_URI         bắt buộc (Secret);  MONGODB_DB mặc định scamradar
  REDIS_URL           bắt buộc (Secret)
  CHECKPOINT_BASE     bắt buộc, ví dụ s3a://checkpoints/stream_detect
  BRANDS_PATH         mặc định data/reference/brands.yaml (image: /opt/app/data/reference)
  WATERMARK           mặc định "5 minutes";  MIN_SCORE mặc định 40
  STATE_TTL_HOURS     mặc định 24
  TRIGGER_SECONDS     mặc định 10;  MAX_OFFSETS_PER_TRIGGER tuỳ chọn
  STARTING_OFFSETS    mặc định latest
"""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from jobs.stream_detect import sink
from jobs.stream_detect.state import track_domains
from jobs.stream_detect.transform import dedupe_certs, explode_names, parse_ct_raw, score_names

JOB_NAME = "stream_detect"


def read_kafka(spark: SparkSession, bootstrap: str, topic: str):
    r = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", os.environ.get("STARTING_OFFSETS", "latest"))
        .option("failOnDataLoss", "false")
    )
    if os.environ.get("MAX_OFFSETS_PER_TRIGGER"):
        r = r.option("maxOffsetsPerTrigger", os.environ["MAX_OFFSETS_PER_TRIGGER"])
    return r.load()


def scored_stream(spark: SparkSession, bootstrap: str, topic: str, brands_bc, watermark, min_score):
    certs = dedupe_certs(parse_ct_raw(read_kafka(spark, bootstrap, topic)), watermark)
    return score_names(explode_names(certs), brands_bc, min_score)


def counts_stream(scored):
    """Số chứng chỉ khớp thương hiệu mỗi phút (event time). Chứng chỉ đã khử trùng theo sha256;
    nhiều tên cùng thương hiệu trong một chứng chỉ chỉ tính một lần."""
    hits = scored.where(F.col("brand_id").isNotNull()).dropDuplicatesWithinWatermark(
        ["sha256", "brand_id"]
    )
    return (
        hits.groupBy("brand_id", F.window("event_time", "1 minute"))
        .count()
        .select(
            "brand_id",
            F.date_format(F.col("window.start"), "yyyyMMddHHmm").alias("minute"),
            F.col("count").alias("n"),
        )
    )


def main() -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "bigd-kafka-kafka-bootstrap.kafka.svc:9092")
    topic = os.environ.get("KAFKA_TOPIC", "ct.raw")
    base = os.environ["CHECKPOINT_BASE"].rstrip("/")
    watermark = os.environ.get("WATERMARK", "5 minutes")
    min_score = int(os.environ.get("MIN_SCORE", "40"))
    ttl_ms = int(float(os.environ.get("STATE_TTL_HOURS", "24")) * 3600 * 1000)
    trigger = f"{int(os.environ.get('TRIGGER_SECONDS', '10'))} seconds"
    conf = {
        "kafka_bootstrap": bootstrap,
        "alerts_topic": os.environ.get("ALERTS_TOPIC", "alerts.v1"),
        "mongodb_uri": os.environ["MONGODB_URI"],
        "mongodb_db": os.environ.get("MONGODB_DB", "scamradar"),
        "redis_url": os.environ["REDIS_URL"],
    }
    spark = (
        SparkSession.builder.appName(JOB_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    import scamradar_core
    from scamradar_core.brands import default_brands_path

    path = Path(os.environ.get("BRANDS_PATH") or default_brands_path())
    brands_bc = spark.sparkContext.broadcast(path.read_text(encoding="utf-8"))
    rule_version = f"core-{scamradar_core.__version__}"

    scored = scored_stream(spark, bootstrap, topic, brands_bc, watermark, min_score)
    alerts = (
        track_domains(scored, rule_version, ttl_ms)
        .writeStream.outputMode("update")
        .foreachBatch(
            lambda df, i: print(
                f"[{JOB_NAME}] {sink.process_alerts_batch(df, i, conf)}", flush=True
            )
        )
        .option("checkpointLocation", f"{base}/alerts")
        .trigger(processingTime=trigger)
        .start()
    )
    counts = (
        counts_stream(scored_stream(spark, bootstrap, topic, brands_bc, watermark, min_score))
        .writeStream.outputMode("update")
        .foreachBatch(
            lambda df, i: print(
                f"[{JOB_NAME}] {sink.process_counts_batch(df, i, conf)}", flush=True
            )
        )
        .option("checkpointLocation", f"{base}/counts")
        .trigger(processingTime=trigger)
        .start()
    )
    spark.streams.awaitAnyTermination()
    alerts.stop()
    counts.stop()


if __name__ == "__main__":
    main()
