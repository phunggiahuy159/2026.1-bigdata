"""Chọn domain từ alerts.v1 (Spark local) và DDL khớp contract; MERGE thật cần ICEBERG_JAR."""

import json
import os
import re
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import types as T

from enrichment.ddl import CREATE_TABLE
from enrichment.job import alert_domains, pending_domains

ROOT = Path(__file__).resolve().parents[2]
JAR = os.environ.get("ICEBERG_JAR")
NOW = datetime(2026, 12, 12, 8, 0, tzinfo=UTC)


def norm(sql: str) -> str:
    sql = "\n".join(line for line in sql.splitlines() if not line.startswith("--"))
    return re.sub(r"\s+", " ", sql).strip().rstrip(";")


def test_ddl_matches_contract():
    contract = (ROOT / "contracts/iceberg/silver.enrichment.sql").read_text(encoding="utf-8")
    assert norm(CREATE_TABLE) == norm(contract)


def alerts_df(spark, values):
    return spark.createDataFrame(
        [(v,) for v in values], T.StructType([T.StructField("value", T.StringType())])
    )


def test_alert_domains_validates_and_dedupes(spark):
    values = [
        json.dumps({"domain": "abc.example", "score": 80}),
        json.dumps({"domain": "abc.example", "score": 90}),  # cảnh báo lặp
        json.dumps({"domain": "xn--abc-9ua.example"}),
        json.dumps({"domain": "Bad Domain!"}),  # sai pattern của contract
        json.dumps({"domain": None}),
        json.dumps({"score": 5}),
        "không phải json",
    ]
    got = sorted(r["domain"] for r in alert_domains(alerts_df(spark, values)).collect())
    assert got == ["abc.example", "xn--abc-9ua.example"]


def test_pending_domains_skips_recently_enriched_and_caps(spark):
    domains = spark.createDataFrame([("a.example",), ("b.example",), ("c.example",)], ["domain"])
    schema = T.StructType(
        [
            T.StructField("registered_domain", T.StringType()),
            T.StructField("lookup_ts", T.TimestampType()),
        ]
    )
    enriched = spark.createDataFrame(
        [
            ("a.example", NOW - timedelta(hours=2)),  # mới làm giàu: bỏ qua
            ("b.example", NOW - timedelta(days=3)),  # đã cũ: làm lại
        ],
        schema,
    )
    since = NOW - timedelta(hours=24)
    assert pending_domains(domains, enriched, since, 10) == ["b.example", "c.example"]
    assert pending_domains(domains, enriched, since, 1) == ["b.example"]


@pytest.mark.skipif(
    not JAR or not Path(JAR).is_file(), reason="đặt ICEBERG_JAR để chạy với Iceberg thật"
)
def test_merge_against_local_iceberg_catalog():
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "libs")])}
    out = subprocess.run(
        [sys.executable, str(ROOT / "tests/enrichment/iceberg_local_check.py")],
        env=env,
        capture_output=True,
        text=True,
        timeout=900,
    )
    assert out.returncode == 0, out.stdout[-2000:] + out.stderr[-4000:]
    assert "ICEBERG_LOCAL_OK" in out.stdout
