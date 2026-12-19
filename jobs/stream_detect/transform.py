"""Biến đổi thuần DataFrame cho stream_detect: bản ghi Kafka ct.raw -> điểm theo domain gốc.

Không có I/O nên test được bằng SparkSession local. Các bước nhận và trả DataFrame (streaming hoặc
batch). Trạng thái theo domain nằm ở state.py.
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Chỉ các trường của ct.raw mà job cần (contracts/kafka/ct.raw.schema.json); trường khác bị bỏ.
RAW_SCHEMA = T.StructType(
    [
        T.StructField("sha256", T.StringType()),
        T.StructField("seen_ts", T.LongType()),
        T.StructField("update_type", T.StringType()),
        T.StructField("all_domains", T.ArrayType(T.StringType())),
    ]
)

SCORE_SCHEMA = T.StructType(
    [
        T.StructField("domain", T.StringType()),
        T.StructField("score", T.IntegerType()),
        T.StructField("brand_id", T.StringType()),
        T.StructField("reasons", T.ArrayType(T.StringType())),
    ]
)

SCORED_COLUMNS = [
    "sha256",
    "seen_ts",
    "event_time",
    "fqdn",
    "domain",
    "score",
    "brand_id",
    "reasons",
]

# tên hợp lệ sau khi làm sạch: chữ thường ASCII, ít nhất hai nhãn; IP bị loại riêng
_FQDN_RE = r"^[a-z0-9_]([a-z0-9_.-]*[a-z0-9_])?\.[a-z0-9_.-]*[a-z0-9_]$"
_IPV4_RE = r"^\d{1,3}(\.\d{1,3}){3}$"

# Bản ghi ct.scored: một dòng mỗi (chứng chỉ, tên) đã chấm điểm; event_time suy ra từ seen_ts.
SCORED_SCHEMA = T.StructType(
    [
        T.StructField("sha256", T.StringType()),
        T.StructField("seen_ts", T.LongType()),
        T.StructField("fqdn", T.StringType()),
        T.StructField("domain", T.StringType()),
        T.StructField("score", T.IntegerType()),
        T.StructField("brand_id", T.StringType()),
        T.StructField("reasons", T.ArrayType(T.StringType())),
    ]
)

_BRANDS_CACHE: dict[int, object] = {}


def parse_ct_raw(kafka_df: DataFrame) -> DataFrame:
    """Cột `value` của nguồn Kafka -> sha256, seen_ts, event_time, update_type, all_domains.

    Bản ghi hỏng (JSON lỗi, thiếu trường bắt buộc, sha256 sai dạng, không có tên nào) bị bỏ ở đây:
    stream_bronze (P2) đã đẩy chúng vào ct.dlq, job này chỉ chấm điểm bản ghi hợp lệ.
    """
    raw = F.from_json(F.col("value").cast("string"), RAW_SCHEMA)
    df = kafka_df.select(raw.alias("r")).select("r.*")
    ok = (
        F.coalesce(F.col("sha256").rlike("^[0-9a-f]{64}$"), F.lit(False))
        & F.col("seen_ts").isNotNull()
        & (F.size("all_domains") > 0)
    )
    return df.where(ok).withColumn("event_time", (F.col("seen_ts") / 1000).cast("timestamp"))


def dedupe_certs(df: DataFrame, watermark_delay: str) -> DataFrame:
    """Khử trùng theo sha256 trong cửa sổ watermark (trùng giữa hai collector, Kafka giao lại).

    `withWatermark` đặt trước dedup để state chỉ giữ khoá trong cửa sổ; bản đến quá muộn bị bỏ.
    """
    return df.withWatermark("event_time", watermark_delay).dropDuplicatesWithinWatermark(["sha256"])


def explode_names(df: DataFrame) -> DataFrame:
    """Một dòng mỗi (chứng chỉ, tên): chữ thường, bỏ dấu chấm cuối và `*.` đầu; loại IP, tên lạ."""

    def clean(n):
        return F.regexp_replace(F.regexp_replace(F.lower(F.trim(n)), r"\.$", ""), r"^\*\.", "")

    names = F.array_distinct(F.transform("all_domains", clean))
    out = df.withColumn("fqdn", F.explode(names)).drop("all_domains")
    return out.where(F.col("fqdn").rlike(_FQDN_RE) & ~F.col("fqdn").rlike(_IPV4_RE))


def _scorer(brands_yaml: str):
    """Scorer dựng một lần cho mỗi tiến trình Python worker từ nội dung brands.yaml đã broadcast."""
    from scamradar_core import Scorer, load_brands_text

    key = hash(brands_yaml)
    if key not in _BRANDS_CACHE:
        _BRANDS_CACHE[key] = Scorer(load_brands_text(brands_yaml))
    return _BRANDS_CACHE[key]


_SCORE_CACHE: dict[tuple[int, str], tuple] = {}
_SCORE_CACHE_MAX = 50_000


def _score_cached(brands_yaml: str, fqdn: str) -> tuple:
    """Điểm theo fqdn, nhớ trong tiến trình worker: các truy vấn của job đọc cùng nguồn nên chấm
    cùng tên; kết quả chỉ phụ thuộc (brands.yaml, fqdn). Bật bằng SCORE_CACHE=1; đầy thì xoá hết."""

    def compute():
        r = _scorer(brands_yaml).score(fqdn)
        return (r.domain, r.score, r.brand_id, r.reasons)

    if os.environ.get("SCORE_CACHE", "1") != "1":
        return compute()
    key = (hash(brands_yaml), fqdn)
    hit = _SCORE_CACHE.get(key)
    if hit is None:
        if len(_SCORE_CACHE) >= _SCORE_CACHE_MAX:
            _SCORE_CACHE.clear()
        hit = _SCORE_CACHE[key] = compute()
    return hit


def score_names(
    df: DataFrame, brands_bc, min_score: int, prefilter_regex: str | None = None
) -> DataFrame:
    """Chấm điểm từng tên bằng scamradar_core (UDF); giữ domain gốc có điểm >= min_score.

    `brands_bc` là Broadcast chứa nội dung brands.yaml; executor tự dựng Scorer, không đọc file.
    Chính chủ và other_domains có điểm 0 nên bị lọc ở đây. `prefilter_regex` (tuỳ chọn, xem
    prefilter.py) loại trước phía JVM những tên không thể khớp thương hiệu.
    """
    if prefilter_regex:
        from jobs.stream_detect.prefilter import prefilter_condition

        df = df.where(prefilter_condition(F.col("fqdn"), prefilter_regex))

    @F.udf(returnType=SCORE_SCHEMA)
    def score(fqdn):
        return _score_cached(brands_bc.value, fqdn)

    return (
        df.withColumn("s", score("fqdn"))
        .where((F.col("s.score") >= min_score) & (F.col("s.domain") != ""))
        .select(
            "sha256",
            "seen_ts",
            "event_time",
            "fqdn",
            F.col("s.domain").alias("domain"),
            F.col("s.score").alias("score"),
            F.col("s.brand_id").alias("brand_id"),
            F.col("s.reasons").alias("reasons"),
        )
    )


def to_scored_records(scored: DataFrame) -> DataFrame:
    """Dòng đã chấm -> (key = domain gốc, value = JSON SCORED_SCHEMA) để ghi Kafka ct.scored."""
    cols = [f.name for f in SCORED_SCHEMA.fields]
    return scored.select(F.col("domain").alias("key"), F.to_json(F.struct(*cols)).alias("value"))


def parse_scored(kafka_df: DataFrame, watermark_delay: str) -> DataFrame:
    """Cột `value` của ct.scored -> SCORED_COLUMNS, có event_time và watermark cho state/dedup."""
    df = kafka_df.select(F.from_json(F.col("value").cast("string"), SCORED_SCHEMA).alias("r"))
    df = df.select("r.*").where(F.col("sha256").isNotNull() & F.col("seen_ts").isNotNull())
    df = df.withColumn("event_time", (F.col("seen_ts") / 1000).cast("timestamp"))
    return df.select(*SCORED_COLUMNS).withWatermark("event_time", watermark_delay)
