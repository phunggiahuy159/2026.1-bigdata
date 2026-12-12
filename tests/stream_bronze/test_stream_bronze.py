"""stream_bronze: biến đổi, định tuyến lỗi sang DLQ và ghi idempotent. Chạy Spark local."""

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import pytest

from ingestion.certstream.parse import parse_message
from jobs.stream_bronze.sink import process_batch
from jobs.stream_bronze.transform import (
    BRONZE_COLUMNS,
    parse_kafka,
    to_bronze,
    to_dlq,
    with_validation,
)

ROOT = Path(__file__).resolve().parents[2]
FRAMES = json.loads((ROOT / "tests/fixtures/certstream/frames.json").read_text(encoding="utf-8"))
CERTS = [f for f in FRAMES if f["message_type"] == "certificate_update"]
SEEN_TS = 1792830800123


def good_value(i: int = 0, **override) -> str:
    rec = parse_message(json.dumps(CERTS[i]), SEEN_TS + i, "c-1")
    rec.update(override)
    return json.dumps(rec)


def kafka_df(spark, values, start_offset=100):
    """Giả lập nguồn Kafka: value (binary), partition, offset, timestamp."""
    rows = [
        (
            None if v is None else v.encode(),
            2,
            start_offset + i,
            datetime.fromtimestamp(1792830900, UTC),
        )
        for i, v in enumerate(values)
    ]
    return spark.createDataFrame(
        rows, "value binary, partition int, offset long, timestamp timestamp"
    )


def test_columns_match_iceberg_ddl():
    ddl = (ROOT / "contracts/iceberg/bronze.ct_certs.sql").read_text(encoding="utf-8")
    body = ddl.split("(", 1)[1].split(")\nUSING", 1)[0]
    cols = re.findall(r"^\s{2}(\w+)\s+([A-Z]+)", body, re.M)
    assert [c for c, _ in cols] == BRONZE_COLUMNS


def test_good_rows_map_to_bronze(spark):
    df = kafka_df(spark, [good_value(i) for i in range(len(CERTS))])
    out = to_bronze(with_validation(parse_kafka(df)))
    assert out.columns == BRONZE_COLUMNS
    rows = {r["cert_index"]: r for r in out.collect()}
    assert len(rows) == len(CERTS)
    r = rows[CERTS[0]["data"]["cert_index"]]
    assert r["sha256"] == "01" * 32 and r["all_domains"] == ["www.example.com"]
    assert r["not_before"].timestamp() == 1792827253  # mili giây của fixture, đổi đúng sang giây
    assert r["seen_ts"].timestamp() == pytest.approx(SEEN_TS / 1000)
    assert (r["kafka_partition"], r["kafka_offset"]) == (2, 100)
    assert r["issuer_o"] == "Example Trust" and r["subject_cn"] == "www.example.com"
    assert r["log_url"] == "https://ct.example.test/2027"


@pytest.mark.parametrize(
    "value,error_type",
    [
        ("not json", "invalid_json"),
        ("{", "invalid_json"),
        (None, "invalid_json"),
        (json.dumps({"sha256": "ab" * 32}), "missing_field"),
        (good_value(sha256="XYZ"), "invalid_field"),
        (good_value(update_type="Other"), "invalid_field"),
        (good_value(cert_index=-5), "invalid_field"),
        (good_value(all_domains=["a.example.com", ""]), "invalid_field"),
        (good_value(not_before=None), "missing_field"),
    ],
)
def test_bad_rows_go_to_dlq(spark, value, error_type):
    validated = with_validation(parse_kafka(kafka_df(spark, [value])))
    assert to_bronze(validated).count() == 0
    row = validated.select("error_type").collect()[0]
    assert row["error_type"] == error_type
    dlq = to_dlq(validated).collect()
    assert len(dlq) == 1
    rec = json.loads(dlq[0]["value"])
    assert rec["error_type"] == error_type and rec["error_message"]
    assert isinstance(rec["seen_ts"], int) and rec["collector_id"]
    assert rec["payload"] == (value or "")


def test_dlq_record_keeps_collector_and_truncates(spark):
    big = good_value(sha256="XYZ", extra="x" * 70000)
    rec = json.loads(
        to_dlq(with_validation(parse_kafka(kafka_df(spark, [big])))).collect()[0]["value"]
    )
    assert rec["collector_id"] == "c-1" and rec["seen_ts"] == SEEN_TS
    assert len(rec["payload"]) == 65536 and rec["payload_truncated"] is True
    assert to_dlq(with_validation(parse_kafka(kafka_df(spark, ["x"])))).collect()[0]["key"] is None


class ParquetSink:
    """Sink thay Iceberg trong test: mỗi batch một thư mục Parquet; nhớ batch đã ghi."""

    def __init__(self, base: Path):
        self.base = base

    def committed(self, query_id, batch_id):
        return (self.base / f"q={query_id}" / f"batch={batch_id}").exists()

    def append(self, df, query_id, batch_id):
        df.write.parquet(str(self.base / f"q={query_id}" / f"batch={batch_id}"))


def test_process_batch_splits_and_is_idempotent_on_replay(spark, tmp_path):
    values = [good_value(0), "garbage", good_value(1), good_value(2, sha256="bad")]
    df = kafka_df(spark, values)
    sink, dlq_out = ParquetSink(tmp_path), []
    stats = process_batch(
        df, "qA", 7, sink, lambda d: dlq_out.extend(r["value"] for r in d.collect())
    )
    assert stats == {"good": 2, "bad": 2, "skipped": 0}
    assert spark.read.parquet(str(tmp_path / "q=qA" / "batch=7")).count() == 2
    assert len(dlq_out) == 2

    # chạy lại cùng batch sau khi "driver chết": bronze không ghi thêm, DLQ at-least-once
    stats = process_batch(
        df, "qA", 7, sink, lambda d: dlq_out.extend(r["value"] for r in d.collect())
    )
    assert stats["skipped"] == 1
    assert spark.read.parquet(str(tmp_path / "q=qA" / "batch=7")).count() == 2
    assert len(dlq_out) == 4

    # batch kế tiếp ghi bình thường
    process_batch(kafka_df(spark, [good_value(3)], start_offset=200), "qA", 8, sink, None)
    assert spark.read.parquet(str(tmp_path / "q=qA" / "batch=8")).count() == 1


def test_empty_batch(spark, tmp_path):
    stats = process_batch(kafka_df(spark, []), "qA", 1, ParquetSink(tmp_path), None)
    assert stats == {"good": 0, "bad": 0, "skipped": 0}


def test_new_checkpoint_does_not_skip_batches(spark, tmp_path):
    """Checkpoint mới -> query_id mới, batch_id về 0: dữ liệu mới vẫn phải vào bảng."""
    sink = ParquetSink(tmp_path)
    assert process_batch(kafka_df(spark, [good_value(0)]), "qA", 0, sink, None)["good"] == 1
    stats = process_batch(kafka_df(spark, [good_value(1)], start_offset=0), "qB", 0, sink, None)
    assert stats == {"good": 1, "bad": 0, "skipped": 0}
    assert spark.read.parquet(str(tmp_path / "q=qB" / "batch=0")).count() == 1
    # cùng query, cùng batch thì vẫn bị bỏ qua
    assert process_batch(kafka_df(spark, [good_value(1)]), "qB", 0, sink, None)["skipped"] == 1


def test_query_id_available_inside_foreach_batch_and_stable_per_checkpoint(spark, tmp_path):
    """job.py lấy query_id bằng local property; kiểm trên streaming query thật (nguồn rate)."""
    from jobs.stream_bronze.job import QUERY_ID_PROPERTY

    def run(checkpoint):
        seen = []

        def handle(df, batch_id):
            seen.append(spark.sparkContext.getLocalProperty(QUERY_ID_PROPERTY))

        q = (
            spark.readStream.format("rate")
            .option("rowsPerSecond", 5)
            .load()
            .writeStream.foreachBatch(handle)
            .option("checkpointLocation", str(checkpoint))
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()
        return seen, q.id

    first_seen, first_id = run(tmp_path / "ck1")
    assert first_seen and first_seen[0] == first_id  # local property đúng là id của query
    assert run(tmp_path / "ck1")[1] == first_id  # khởi động lại cùng checkpoint: id giữ nguyên
    assert run(tmp_path / "ck2")[1] != first_id  # checkpoint mới: id mới


def test_cert_without_names_is_kept_in_bronze(spark):
    """CertStream có cert không có tên (CN/SAN rỗng): dữ liệu hợp lệ, không được vào DLQ."""
    df = kafka_df(spark, [good_value(all_domains=[], subject={"CN": None})])
    validated = with_validation(parse_kafka(df))
    rows = to_bronze(validated).collect()
    assert len(rows) == 1 and rows[0]["all_domains"] == []
    assert to_dlq(validated).count() == 0


def test_iceberg_sink_queries_snapshots_only_for_first_batch():
    """Quét .snapshots mỗi batch làm driver phình bộ nhớ: chỉ kiểm batch đầu của mỗi query."""
    from unittest.mock import MagicMock

    from jobs.stream_bronze.sink import IcebergSink

    spark = MagicMock()
    spark.sql.return_value.take.return_value = []
    sink = IcebergSink(spark, "bronze.ct_certs", "stream_bronze")
    assert sink.committed("q1", 7) is False  # batch đầu: có kiểm
    assert spark.sql.call_count == 1
    assert [sink.committed("q1", b) for b in (8, 9, 10)] == [False] * 3
    assert spark.sql.call_count == 1  # batch sau không truy vấn
    sink.committed("q1", 5)  # batch_id lùi lại: kiểm lại cho an toàn
    assert spark.sql.call_count == 2
    sink.committed("q2", 1)  # query mới (checkpoint mới): kiểm lại
    assert spark.sql.call_count == 3


def test_iceberg_sink_still_detects_replayed_first_batch():
    from unittest.mock import MagicMock

    from jobs.stream_bronze.sink import IcebergSink

    spark = MagicMock()
    spark.sql.return_value.take.return_value = [object()]  # đã có snapshot của batch này
    assert IcebergSink(spark, "bronze.ct_certs", "stream_bronze").committed("q1", 7) is True
