import re
from pathlib import Path

from jobs.batch_ml import ddl
from jobs.batch_timeseries import ddl as ts_ddl

ICEBERG = Path(__file__).resolve().parents[2] / "contracts" / "iceberg"


def norm(sql: str) -> str:
    sql = re.sub(r"--[^\n]*", "", sql)
    return re.sub(r"\s+", " ", sql).strip().rstrip(";").strip()


def contract(table: str) -> str:
    return norm((ICEBERG / f"{table}.sql").read_text(encoding="utf-8"))


def test_ddl_matches_contract():
    assert norm(ddl.LABELS) == contract("silver.labels")
    assert norm(ddl.SCORES) == contract("gold.domain_scores")
    assert norm(ts_ddl.TABLE) == contract("gold.alert_hourly")
