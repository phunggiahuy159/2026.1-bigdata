"""Điểm vào: spark-submit jobs/stream_detect/job.py (cấu hình qua biến môi trường).

Chấm điểm MỘT lần: truy vấn `score` đọc ct.raw (parse, dedupe, tách tên, prefilter, chấm điểm, lọc
MIN_SCORE) rồi ghi Kafka SCORED_TOPIC (mặc định ct.scored); alerts, counts, totals đọc ct.scored.
Kafka sink là at-least-once: dòng có thể trùng sau khi khôi phục; alerts khử trùng nhờ state theo
domain, counts khử trùng (sha256, brand_id) trong watermark nên chỉ đếm trùng khi bản trùng đến
sau khi state đã bị dọn. Các truy vấn mỗi truy vấn một checkpoint riêng dưới CHECKPOINT_BASE
(đổi output mode thì phải dùng checkpoint mới). Ba output mode, mỗi mode một việc:
  alerts  (APPEND, applyInPandasWithState): mỗi dòng là một cảnh báo đã chốt, không bao giờ bị sửa,
          nên append; chỉ domain mới hoặc điểm tăng -> Kafka alerts.v1 + MongoDB + Redis top.
  counts  (UPDATE, agg thương hiệu x phút): chỉ ghi lại các cặp đổi giá trị -> Redis
          cnt:{brand}:{minute}. Append sẽ chờ hết watermark mới ra; complete ghi lại mọi cặp.
  totals  (COMPLETE, agg thương hiệu x 1 giờ; ENABLE_TOTALS=1, deploy đã bật): bảng nhỏ, ghi lại
          toàn bộ mỗi batch, in top 10 ra log. Complete giữ mọi nhóm trong state (watermark không
          dọn), chỉ hợp với bảng nhỏ có số nhóm chặn trên (114 thương hiệu x số giờ).
Biến môi trường:
  KAFKA_BOOTSTRAP     mặc định bigd-kafka-kafka-bootstrap.kafka.svc:9092
  KAFKA_TOPIC         mặc định ct.raw;  ALERTS_TOPIC mặc định alerts.v1
  SCORED_TOPIC        mặc định ct.scored (topic trung gian, do P1 tạo)
  MONGODB_URI         bắt buộc (Secret);  MONGODB_DB mặc định scamradar
  REDIS_URL           bắt buộc (Secret);  REDIS_DB tuỳ chọn thay số db cuối URL (chỉ khi đo)
  MONGO_COLL_PREFIX   tiền tố tên collection (chỉ khi đo, để không ghi vào alerts/domains thật)
  CHECKPOINT_BASE     bắt buộc, ví dụ s3a://checkpoints/stream_detect
  BRANDS_PATH         mặc định data/reference/brands.yaml (image: /opt/app/data/reference)
  WATERMARK           mặc định "5 minutes";  MIN_SCORE mặc định 40
  STATE_TTL_HOURS     mặc định 24
  TRIGGER_SECONDS     mặc định 10;  MAX_OFFSETS_PER_TRIGGER tuỳ chọn
  STARTING_OFFSETS    mặc định latest
  ENABLE_TOTALS       "1" bật truy vấn totals (complete); TOTALS_KEEP_HOURS mặc định 24
"""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from jobs.stream_detect import sink
from jobs.stream_detect.state import track_domains
from jobs.stream_detect.transform import (
    dedupe_certs,
    explode_names,
    parse_ct_raw,
    parse_scored,
    score_names,
    to_scored_records,
)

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


def scored_stream(
    spark: SparkSession,
    bootstrap: str,
    topic: str,
    brands_bc,
    watermark,
    min_score,
    prefilter_regex=None,
):
    """ct.raw -> dòng đã chấm điểm (dùng cho truy vấn score)."""
    certs = dedupe_certs(parse_ct_raw(read_kafka(spark, bootstrap, topic)), watermark)
    return score_names(explode_names(certs), brands_bc, min_score, prefilter_regex)


def read_scored(spark: SparkSession, bootstrap: str, topic: str, watermark):
    """ct.scored -> dòng đã chấm điểm, có watermark (alerts, counts, totals)."""
    return parse_scored(read_kafka(spark, bootstrap, topic), watermark)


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


def totals_stream(scored, keep_hours: int | None = None):
    """Số chứng chỉ khớp thương hiệu theo cửa sổ 1 giờ: bảng nhỏ cho output mode complete.

    Complete giữ mọi nhóm trong state và watermark không dọn được chúng, nên số nhóm phải có chặn
    trên. Bình thường là 114 thương hiệu x số giờ chạy (tối đa khoảng 2.700 nhóm mỗi ngày, chưa đo
    dung lượng), nhưng một `seen_ts` lệch hàng năm sẽ tạo nhóm mới ngoài ý muốn. Vì vậy với
    `keep_hours` chỉ nhận bản ghi có event_time trong [bây giờ - keep_hours, bây giờ + 1 giờ]. Bộ
    lọc chặn các nhóm do dữ liệu lệch; nó KHÔNG xoá nhóm cũ đã nằm trong state (complete không làm
    được), nên chạy nhiều ngày thì state vẫn tăng; muốn dọn thì xoá checkpoint `{base}/totals`
    (bảng này không lưu ở đâu, chỉ in log).
    """
    if keep_hours:
        now = F.current_timestamp()
        scored = scored.where(
            (F.col("event_time") >= now - F.expr(f"interval {int(keep_hours)} hours"))
            & (F.col("event_time") <= now + F.expr("interval 1 hours"))
        )
    return (
        scored.where(F.col("brand_id").isNotNull())
        .groupBy("brand_id", F.window("event_time", "1 hour"))
        .count()
    )


def print_totals(df, batch_id: int) -> None:
    top = df.orderBy(F.desc("count")).limit(10).collect()  # 10 dòng, không phải dữ liệu lớn
    print(f"[{JOB_NAME}] totals batch={batch_id} top={[(r.brand_id, r['count']) for r in top]}")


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
        "mongodb_prefix": os.environ.get("MONGO_COLL_PREFIX", ""),  # chỉ dùng khi đo (bench)
        "redis_url": os.environ["REDIS_URL"],
    }
    if os.environ.get("REDIS_DB"):
        conf["redis_url"] = conf["redis_url"].rsplit("/", 1)[0] + "/" + os.environ["REDIS_DB"]
    spark = (
        SparkSession.builder.appName(JOB_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    import scamradar_core
    from scamradar_core.brands import default_brands_path

    path = Path(os.environ.get("BRANDS_PATH") or default_brands_path())
    brands_bc = spark.sparkContext.broadcast(path.read_text(encoding="utf-8"))
    pre = None
    if os.environ.get("PREFILTER", "0").lower() in ("1", "true", "yes", "on"):
        from jobs.stream_detect.prefilter import build_prefilter_regex

        pre = build_prefilter_regex(brands_bc.value)  # mặc định tắt: giữ hành vi cũ
    rule_version = f"core-{scamradar_core.__version__}"

    scored_topic = os.environ.get("SCORED_TOPIC", "ct.scored")
    score_q = (
        to_scored_records(
            scored_stream(spark, bootstrap, topic, brands_bc, watermark, min_score, pre)
        )
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", scored_topic)
        .option("checkpointLocation", f"{base}/score")
        .trigger(processingTime=trigger)
        .start()
    )
    scored = read_scored(spark, bootstrap, scored_topic, watermark)
    alerts = (
        track_domains(scored, rule_version, ttl_ms)
        .writeStream.outputMode("append")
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
        counts_stream(read_scored(spark, bootstrap, scored_topic, watermark))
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
    queries = [score_q, alerts, counts]
    if os.environ.get("ENABLE_TOTALS") == "1":
        queries.append(
            totals_stream(
                read_scored(spark, bootstrap, scored_topic, watermark),
                int(os.environ.get("TOTALS_KEEP_HOURS", "24")),
            )
            .writeStream.outputMode("complete")
            .foreachBatch(print_totals)
            .option("checkpointLocation", f"{base}/totals")
            .trigger(processingTime=trigger)
            .start()
        )
    spark.streams.awaitAnyTermination()
    for q in queries:
        q.stop()


if __name__ == "__main__":
    main()
