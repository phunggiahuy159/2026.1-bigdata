"""Điểm vào: spark-submit enrichment/job.py. Job ngắn theo lô: lấy domain có cảnh báo trong
alerts.v1, bỏ domain đã làm giàu gần đây, tra DNS + ASN, ghi silver.enrichment.

Biến môi trường:
  KAFKA_BOOTSTRAP  mặc định bigd-kafka-kafka-bootstrap.kafka.svc:9092
  ALERTS_TOPIC     mặc định alerts.v1
  ASN_DB_PATH      bắt buộc, file ip2asn-combined.tsv[.gz] đã ghim (xem enrichment/asn-version.txt)
  ENRICH_TABLE     mặc định silver.enrichment (cần spark.sql.defaultCatalog trỏ vào catalog REST)
  RESOLVER         IP của resolver DNS; mặc định nameserver đầu tiên trong /etc/resolv.conf
  DNS_QPS          mặc định 20 truy vấn/giây;  DNS_TIMEOUT mặc định 2 giây
  LOOKBACK_HOURS   mặc định 48: chỉ đọc cảnh báo mới hơn mốc này;  TTL_HOURS mặc định 24: domain đã
                   làm giàu trong khoảng này thì bỏ qua
  MAX_DOMAINS      mặc định 2000: trần số domain mỗi lần chạy (tập collect về driver nhỏ và bị chặn)
  ENSURE_TABLE     mặc định 1: tạo namespace silver và bảng nếu chưa có

Chỉ hỏi DNS qua resolver, không mở HTTP hay kết nối tới domain/IP; xem enrichment/dnsclient.py.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from enrichment.asn import AsnDatabase
from enrichment.ddl import ensure_table
from enrichment.dnsclient import RateLimiter, Resolver, system_resolver
from enrichment.pipeline import enrich_domains

log = logging.getLogger("enrichment")
UTC = timezone.utc  # noqa: UP017  (image Spark chạy Python 3.10, chưa có datetime.UTC)
DOMAIN_RE = r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$"  # trùng pattern của contracts/kafka/alerts.v1
CONTRACT_COLUMNS = [
    "registered_domain",
    "lookup_ts",
    "a_records",
    "aaaa_records",
    "ns_records",
    "asn",
    "asn_org",
    "country",
    "dns_status",
]
SCHEMA = T.StructType(
    [
        T.StructField("registered_domain", T.StringType(), False),
        T.StructField("lookup_ts", T.TimestampType(), False),
        T.StructField("a_records", T.ArrayType(T.StringType())),
        T.StructField("aaaa_records", T.ArrayType(T.StringType())),
        T.StructField("ns_records", T.ArrayType(T.StringType())),
        T.StructField("mx_records", T.ArrayType(T.StringType())),
        T.StructField("asn", T.ArrayType(T.IntegerType())),
        T.StructField("asn_org", T.ArrayType(T.StringType())),
        T.StructField("country", T.ArrayType(T.StringType())),
        T.StructField("dns_status", T.StringType()),
    ]
)


def alert_domains(alerts: DataFrame) -> DataFrame:
    """Cột `value` (JSON của alerts.v1) -> domain gốc hợp lệ, không trùng."""
    d = F.get_json_object(F.col("value").cast("string"), "$.domain")
    return (
        alerts.select(d.alias("domain"))
        .where(F.col("domain").isNotNull() & F.col("domain").rlike(DOMAIN_RE))
        .where(F.length("domain") <= 253)
        .distinct()
    )


def pending_domains(
    domains: DataFrame, enriched: DataFrame, since: datetime, limit: int
) -> list[str]:
    """Domain chưa được làm giàu từ mốc `since`; chặn ở `limit` nên collect an toàn."""
    recent = (
        enriched.where(F.col("lookup_ts") >= F.lit(since))
        .select(F.col("registered_domain").alias("domain"))
        .distinct()
    )
    rows = domains.join(recent, "domain", "left_anti").orderBy("domain").limit(limit).collect()
    return [r["domain"] for r in rows]


def merge(spark: SparkSession, table: str, rows: list[dict[str, object]]) -> int:
    """MERGE INTO theo (registered_domain, lookup_ts): chạy lại cùng lô không tạo dòng trùng.

    Chỉ ghi các cột bảng có: mx_records bị bỏ nếu hợp đồng chưa có cột này."""
    if not rows:
        return 0
    df = spark.createDataFrame([tuple(r[f.name] for f in SCHEMA) for r in rows], SCHEMA)
    target = {f.name for f in spark.table(table).schema}
    cols = [c for c in SCHEMA.fieldNames() if c in target]
    df.select(*cols).createOrReplaceTempView("enrichment_batch")
    on = "t.registered_domain = s.registered_domain AND t.lookup_ts = s.lookup_ts"
    names = ", ".join(cols)
    values = ", ".join(f"s.{c}" for c in cols)
    spark.sql(
        f"MERGE INTO {table} t USING enrichment_batch s ON {on} "
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )
    return len(rows)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    env = os.environ
    table = env.get("ENRICH_TABLE", "silver.enrichment")
    now = datetime.now(UTC).replace(microsecond=0)
    spark = SparkSession.builder.appName("enrichment").getOrCreate()
    if env.get("ENSURE_TABLE", "1") == "1":
        ensure_table(spark)
    since_ms = int(
        (now - timedelta(hours=float(env.get("LOOKBACK_HOURS", "48")))).timestamp() * 1000
    )
    alerts = (
        spark.read.format("kafka")
        .option(
            "kafka.bootstrap.servers",
            env.get("KAFKA_BOOTSTRAP", "bigd-kafka-kafka-bootstrap.kafka.svc:9092"),
        )
        .option("subscribe", env.get("ALERTS_TOPIC", "alerts.v1"))
        .option("startingTimestamp", since_ms)
        .option("endingOffsets", "latest")
        .load()
    )
    ttl = timedelta(hours=float(env.get("TTL_HOURS", "24")))
    domains = pending_domains(
        alert_domains(alerts), spark.table(table), now - ttl, int(env.get("MAX_DOMAINS", "2000"))
    )
    log.info("%d domain cần làm giàu", len(domains))
    resolver = Resolver(
        env.get("RESOLVER") or system_resolver(),
        timeout=float(env.get("DNS_TIMEOUT", "2")),
        limiter=RateLimiter(float(env.get("DNS_QPS", "20"))),
    )
    asn_db = AsnDatabase.load(env["ASN_DB_PATH"])
    rows = enrich_domains(domains, resolver, asn_db, now)
    done = merge(spark, table, rows)
    by_status: dict[str, int] = {}
    for r in rows:
        by_status[str(r["dns_status"])] = by_status.get(str(r["dns_status"]), 0) + 1
    print(f"[enrichment] domains={done} status={by_status}")  # noqa: T201


if __name__ == "__main__":
    main()
