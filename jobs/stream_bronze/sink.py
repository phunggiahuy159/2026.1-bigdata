"""Ghi từng micro-batch: bronze.ct_certs (idempotent theo batch_id) và ct.dlq.

Exactly-once vào Iceberg: Spark có thể chạy lại một batch sau khi driver chết (checkpoint chỉ ghi
batch_id đã xong sau khi foreachBatch trả về). Mỗi lần append gắn vào snapshot ba thuộc tính
`bronze.job`, `bronze.query_id`, `bronze.batch_id`; trước khi ghi, nếu đã có snapshot mang đúng bộ
ba đó thì bỏ qua. `query_id` là id của streaming query, lưu trong checkpoint: checkpoint mới thì id
mới, nên batch_id bắt đầu lại từ 0 không bị nhầm với batch cũ (thiếu thì dữ liệu mới bị bỏ
im lặng).
ct.dlq chỉ at-least-once (chạy lại batch có thể gửi lặp bản ghi lỗi); chấp nhận được vì DLQ chỉ để
điều tra.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from .transform import parse_kafka, to_bronze, to_dlq, with_validation

log = logging.getLogger("stream_bronze")


class BatchSink(Protocol):
    def committed(self, query_id: str, batch_id: int) -> bool: ...

    def append(self, df: DataFrame, query_id: str, batch_id: int) -> None: ...


class IcebergSink:
    """Append vào bảng Iceberg, bỏ qua batch đã có snapshot tương ứng."""

    def __init__(self, spark: SparkSession, table: str, job: str):
        self.spark, self.table, self.job = spark, table, job
        # batch_id cao nhất đã kiểm trong tiến trình này, theo query_id
        self._checked: dict[str, int] = {}

    def committed(self, query_id: str, batch_id: int) -> bool:
        # Chỉ batch đầu tiên sau khi (khởi động lại) có thể là batch đã ghi mà chưa kịp commit vào
        # checkpoint; các batch sau có batch_id tăng dần và chưa từng chạy. Quét bảng .snapshots mỗi
        # batch làm driver tốn bộ nhớ theo số snapshot nên chỉ kiểm lần đầu và khi batch_id lùi lại.
        last = self._checked.get(str(query_id))
        if last is not None and batch_id > last:
            self._checked[str(query_id)] = batch_id
            return False
        self._checked[str(query_id)] = batch_id
        q = (
            f"SELECT 1 FROM {self.table}.snapshots "
            "WHERE summary['bronze.job'] = '{job}' AND summary['bronze.query_id'] = '{qid}' "
            "AND summary['bronze.batch_id'] = '{bid}' LIMIT 1"
        ).format(
            job=self.job.replace("'", "''"),
            qid=str(query_id).replace("'", "''"),
            bid=int(batch_id),
        )
        return len(self.spark.sql(q).take(1)) > 0

    def append(self, df: DataFrame, query_id: str, batch_id: int) -> None:
        (
            df.writeTo(self.table)
            .option("snapshot-property.bronze.job", self.job)
            .option("snapshot-property.bronze.query_id", str(query_id))
            .option("snapshot-property.bronze.batch_id", str(int(batch_id)))
            .option("fanout-enabled", "true")  # bảng chia theo days(seen_ts), batch không sắp xếp
            .append()
        )


KafkaWriter = Callable[[DataFrame], None]


def kafka_dlq_writer(bootstrap: str, topic: str) -> KafkaWriter:
    def write(df: DataFrame) -> None:
        (
            df.write.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("topic", topic)
            .option("kafka.acks", "all")
            .option("kafka.enable.idempotence", "true")
            .option("kafka.compression.type", "zstd")
            .save()
        )

    return write


def process_batch(
    kafka_df: DataFrame,
    query_id: str,
    batch_id: int,
    sink: BatchSink,
    dlq_writer: KafkaWriter | None,
) -> dict[str, int]:
    """Xử lý một micro-batch; trả số liệu {good, bad, skipped} để log/metrics."""
    validated = with_validation(parse_kafka(kafka_df)).persist()
    try:
        stats = {"good": 0, "bad": 0, "skipped": 0}
        if sink.committed(query_id, batch_id):
            stats["skipped"] = 1
        else:
            good = to_bronze(validated)
            sink.append(good, query_id, batch_id)
        bad = to_dlq(validated)
        if dlq_writer is not None and not bad.isEmpty():
            dlq_writer(bad)
        counts = validated.groupBy(validated.error_type.isNull().alias("ok")).count().collect()
        for row in counts:
            stats["good" if row["ok"] else "bad"] = row["count"]
        if stats["skipped"]:
            log.warning(
                "bỏ qua batch %s của query %s: đã có snapshot tương ứng (%d dòng hợp lệ không ghi)",
                batch_id,
                query_id,
                stats["good"],
            )
        return stats
    finally:
        validated.unpersist()
