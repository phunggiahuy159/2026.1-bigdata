"""Điểm vào: spark-submit jobs/stream_bronze/job.py (cấu hình qua biến môi trường).

Catalog Iceberg (REST của Lakekeeper) và quyền S3A cấu hình bằng --conf của SparkApplication,
không nằm trong code. Biến môi trường:
  KAFKA_BOOTSTRAP     mặc định bigd-kafka-kafka-bootstrap.kafka.svc:9092
  KAFKA_TOPIC         mặc định ct.raw;  DLQ_TOPIC mặc định ct.dlq
  BRONZE_TABLE        mặc định bronze.ct_certs. Tên không có catalog nên SparkApplication phải đặt
                      spark.sql.defaultCatalog trỏ vào catalog REST (Lakekeeper); hoặc đặt biến này
                      thành <catalog>.bronze.ct_certs
  CHECKPOINT_LOCATION bắt buộc, ví dụ s3a://checkpoints/stream_bronze
  TRIGGER_SECONDS     mặc định 10;  MAX_OFFSETS_PER_TRIGGER tuỳ chọn
  STARTING_OFFSETS    mặc định earliest (chỉ dùng khi chưa có checkpoint)
  ENSURE_TABLE        mặc định 1: tạo namespace bronze và bảng nếu chưa có

Giả định: image Spark copy code vào một thư mục và đặt PYTHONPATH chứa thư mục gốc đó, để
`import jobs.stream_bronze` chạy được (spark-submit chỉ thêm thư mục của script).
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from jobs.stream_bronze.ddl import ensure_table
from jobs.stream_bronze.sink import IcebergSink, kafka_dlq_writer, process_batch

JOB_NAME = "stream_bronze"
QUERY_ID_PROPERTY = "sql.streaming.queryId"


def read_kafka(spark: SparkSession, bootstrap: str, topic: str):
    r = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", os.environ.get("STARTING_OFFSETS", "earliest"))
    )
    if os.environ.get("MAX_OFFSETS_PER_TRIGGER"):
        r = r.option("maxOffsetsPerTrigger", os.environ["MAX_OFFSETS_PER_TRIGGER"])
    return r.load()


def main() -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "bigd-kafka-kafka-bootstrap.kafka.svc:9092")
    checkpoint = os.environ["CHECKPOINT_LOCATION"]
    spark = (
        SparkSession.builder.appName(JOB_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    table = os.environ.get("BRONZE_TABLE", "bronze.ct_certs")
    if os.environ.get("ENSURE_TABLE", "1") == "1":
        ensure_table(spark, table)  # schema theo contracts/iceberg, chỉ tạo khi chưa có
    sink = IcebergSink(spark, table, JOB_NAME)
    dlq = kafka_dlq_writer(bootstrap, os.environ.get("DLQ_TOPIC", "ct.dlq"))

    def handle(df, batch_id):
        query_id = spark.sparkContext.getLocalProperty(QUERY_ID_PROPERTY)
        if not query_id:  # thiếu id thì khoá chống ghi lặp mất tác dụng: dừng thay vì ghi liều
            raise RuntimeError("không lấy được id của streaming query")
        stats = process_batch(df, query_id, batch_id, sink, dlq)
        print(f"[{JOB_NAME}] batch={batch_id} {stats}", flush=True)

    query = (
        read_kafka(spark, bootstrap, os.environ.get("KAFKA_TOPIC", "ct.raw"))
        .writeStream.foreachBatch(handle)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=f"{int(os.environ.get('TRIGGER_SECONDS', '10'))} seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
