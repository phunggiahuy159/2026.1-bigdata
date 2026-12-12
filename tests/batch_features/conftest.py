import os
from datetime import datetime
from pathlib import Path

import pytest

from jobs.batch_silver.contract import ddl_schema


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    # worker Spark cần import được `jobs` và `scamradar_core`
    root = Path(__file__).resolve().parents[2]
    paths = [str(root), str(root / "libs"), os.environ.get("PYTHONPATH", "")]
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in paths if p)

    session = (
        SparkSession.builder.master("local[2]")
        .appName("test_batch_features")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


def ts(text: str) -> datetime:
    """'2026-12-12 10:30' -> datetime naive; Spark đọc theo múi giờ phiên (UTC)."""
    return datetime.fromisoformat(text)


def cert_row(cert_key, fqdn, registered, when, *, sub=None, tld="com", issuer="Let's Encrypt",
             san=2, not_before=None, not_after=None):  # fmt: skip
    when_dt = ts(when)
    return {
        "cert_key": cert_key,
        "fqdn": fqdn,
        "registered_domain": registered,
        "subdomain": sub,
        "tld": tld,
        "is_wildcard": False,
        "has_precert": False,
        "has_final_cert": True,
        "cert_sha256s": [f"sha-{cert_key}"],
        "issuer_o": issuer,
        "not_before": ts(not_before) if not_before else when_dt,
        "not_after": ts(not_after) if not_after else ts("2027-03-12 00:00"),
        "san_count": san,
        "cert_ts": when_dt,
        "last_seen_ts": when_dt,
    }


@pytest.fixture
def make_silver(spark):
    from pyspark.sql import SparkSession  # noqa: F401

    def build(rows):
        return spark.createDataFrame(rows, ddl_schema("silver.cert_domains"))

    return build
