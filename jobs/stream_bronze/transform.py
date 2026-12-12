"""Biến đổi thuần DataFrame cho stream_bronze: bản ghi Kafka ct.raw -> bronze.ct_certs hoặc ct.dlq.

Không có I/O ở đây nên test được bằng SparkSession local. Schema theo contracts/kafka/ct.raw và
contracts/iceberg/bronze.ct_certs.sql.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

CORRUPT = "_corrupt"
DLQ_PAYLOAD_LIMIT = 65536
DLQ_COLLECTOR_ID = "stream_bronze"

_NAME = T.StructType(
    [T.StructField("CN", T.StringType()), T.StructField("O", T.StringType())]
)  # chỉ cột cần cho bronze; các khoá khác của subject/issuer bị bỏ khi parse

RAW_SCHEMA = T.StructType(
    [
        T.StructField("sha256", T.StringType()),
        T.StructField("seen_ts", T.LongType()),
        T.StructField("collector_id", T.StringType()),
        T.StructField("update_type", T.StringType()),
        T.StructField("cert_index", T.LongType()),
        T.StructField("cert_link", T.StringType()),
        T.StructField("ct_seen", T.LongType()),
        T.StructField("submission_ts", T.LongType()),
        T.StructField(
            "source",
            T.StructType(
                [T.StructField("name", T.StringType()), T.StructField("url", T.StringType())]
            ),
        ),
        T.StructField("not_before", T.LongType()),
        T.StructField("not_after", T.LongType()),
        T.StructField("serial_number", T.StringType()),
        T.StructField("fingerprint", T.StringType()),
        T.StructField("signature_algorithm", T.StringType()),
        T.StructField("is_ca", T.BooleanType()),
        T.StructField("subject", _NAME),
        T.StructField("issuer", _NAME),
        T.StructField("all_domains", T.ArrayType(T.StringType())),
        T.StructField(CORRUPT, T.StringType()),
    ]
)

REQUIRED = [
    "sha256",
    "seen_ts",
    "collector_id",
    "update_type",
    "cert_index",
    "source.name",
    "source.url",
    "not_before",
    "not_after",
    "all_domains",
]

BRONZE_COLUMNS = [
    "sha256",
    "update_type",
    "all_domains",
    "subject_cn",
    "issuer_cn",
    "issuer_o",
    "serial_number",
    "fingerprint",
    "signature_algorithm",
    "is_ca",
    "not_before",
    "not_after",
    "cert_index",
    "cert_link",
    "source_name",
    "log_url",
    "ct_seen",
    "submission_ts",
    "seen_ts",
    "collector_id",
    "kafka_partition",
    "kafka_offset",
]


def parse_kafka(kafka_df: DataFrame) -> DataFrame:
    """Cột `value` (binary) của nguồn Kafka -> `raw` (struct ct.raw), `payload`, vị trí Kafka.

    Mọi dòng được giữ lại, kể cả khi JSON hỏng (raw.* null, raw._corrupt có nội dung).
    """
    payload = F.col("value").cast("string")
    raw = F.from_json(
        payload, RAW_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT}
    )
    return kafka_df.select(
        raw.alias("raw"),
        payload.alias("payload"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        (F.col("timestamp").cast("double") * 1000).cast("long").alias("kafka_ts_ms"),
    )


def with_validation(parsed: DataFrame) -> DataFrame:
    """Thêm `error_type`, `error_message` (null nếu hợp lệ), theo enum của ct.dlq."""
    r = F.col("raw")
    missing_all = F.concat_ws(
        ",",
        *[F.when(r.getField(c.split(".")[0]).isNull(), F.lit(c)) for c in REQUIRED if "." not in c],
        *[F.when(r["source"].getField(c).isNull(), F.lit(f"source.{c}")) for c in ("name", "url")],
    )
    # cert không có tên (client auth, S/MIME...) là dữ liệu hợp lệ nên vẫn vào bronze với mảng rỗng;
    # chỉ phần tử null hoặc rỗng mới là lỗi
    bad_domains = F.exists(r["all_domains"], lambda d: d.isNull() | (d == ""))
    invalid = F.concat_ws(
        ",",
        F.when(~F.coalesce(r["sha256"].rlike("^[0-9a-f]{64}$"), F.lit(True)), F.lit("sha256")),
        F.when(
            ~F.coalesce(r["update_type"].isin("X509LogEntry", "PrecertLogEntry"), F.lit(True)),
            F.lit("update_type"),
        ),
        F.when(r["cert_index"] < 0, F.lit("cert_index")),
        F.when(F.coalesce(bad_domains, F.lit(False)), F.lit("all_domains")),
    )
    is_json_bad = r[CORRUPT].isNotNull() | F.col("payload").isNull()
    err_type = (
        F.when(is_json_bad, "invalid_json")
        .when(missing_all != "", "missing_field")
        .when(invalid != "", "invalid_field")
    )
    err_msg = (
        F.when(is_json_bad, "không phải JSON ct.raw hợp lệ")
        .when(missing_all != "", F.concat(F.lit("thiếu hoặc sai kiểu: "), missing_all))
        .when(invalid != "", F.concat(F.lit("giá trị không hợp lệ: "), invalid))
    )
    return parsed.withColumn("error_type", err_type).withColumn("error_message", err_msg)


def to_bronze(validated: DataFrame) -> DataFrame:
    """Dòng hợp lệ -> cột của bronze.ct_certs (mili giây -> TIMESTAMP UTC)."""
    r = F.col("raw")
    ts = F.timestamp_millis
    return validated.where(F.col("error_type").isNull()).select(
        r["sha256"].alias("sha256"),
        r["update_type"].alias("update_type"),
        r["all_domains"].alias("all_domains"),
        r["subject"]["CN"].alias("subject_cn"),
        r["issuer"]["CN"].alias("issuer_cn"),
        r["issuer"]["O"].alias("issuer_o"),
        r["serial_number"].alias("serial_number"),
        r["fingerprint"].alias("fingerprint"),
        r["signature_algorithm"].alias("signature_algorithm"),
        r["is_ca"].alias("is_ca"),
        ts(r["not_before"]).alias("not_before"),
        ts(r["not_after"]).alias("not_after"),
        r["cert_index"].alias("cert_index"),
        r["cert_link"].alias("cert_link"),
        r["source"]["name"].alias("source_name"),
        r["source"]["url"].alias("log_url"),
        ts(r["ct_seen"]).alias("ct_seen"),
        ts(r["submission_ts"]).alias("submission_ts"),
        ts(r["seen_ts"]).alias("seen_ts"),
        r["collector_id"].alias("collector_id"),
        F.col("kafka_partition").cast("int").alias("kafka_partition"),
        F.col("kafka_offset").alias("kafka_offset"),
    )


def to_dlq(validated: DataFrame) -> DataFrame:
    """Dòng lỗi -> (`key`, `value`) để ghi vào Kafka ct.dlq theo contracts/kafka/ct.dlq.

    key là sha256 nếu lấy được (ct.raw không cho kèm sha256 sai định dạng thì vẫn dùng làm key).
    """
    r = F.col("raw")
    payload = F.coalesce(F.col("payload"), F.lit(""))
    record = F.struct(
        F.coalesce(r["seen_ts"], F.col("kafka_ts_ms")).alias("seen_ts"),
        F.coalesce(r["collector_id"], F.lit(DLQ_COLLECTOR_ID)).alias("collector_id"),
        F.col("error_type"),
        F.col("error_message"),
        F.substring(payload, 1, DLQ_PAYLOAD_LIMIT).alias("payload"),
        (F.length(payload) > DLQ_PAYLOAD_LIMIT).alias("payload_truncated"),
    )
    return validated.where(F.col("error_type").isNotNull()).select(
        r["sha256"].alias("key"), F.to_json(record).alias("value")
    )
