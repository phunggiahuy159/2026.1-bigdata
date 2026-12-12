import re
from datetime import UTC, date, datetime, timedelta

import pytest

from jobs.batch_silver import ddl
from jobs.batch_silver.contract import ICEBERG_DIR
from jobs.batch_silver.job import compute_updates, parse_hours
from jobs.batch_silver.transforms import build_cert_domains, window_bounds

D0, D1, D2, D3 = (date(2026, 10, d) for d in (20, 21, 22, 23))


def contract_sql(table):
    sql = (ICEBERG_DIR / f"{table}.sql").read_text(encoding="utf-8")
    body = "\n".join(ln for ln in sql.splitlines() if not ln.startswith("--"))
    return re.sub(r"\s+", " ", body).strip().rstrip(";").strip()


def test_ddl_matches_contract():
    assert re.sub(r"\s+", " ", ddl.CREATE_TABLE).strip() == contract_sql("silver.cert_domains")
    assert ddl.CREATE_NAMESPACE == "CREATE NAMESPACE IF NOT EXISTS silver"


def test_window_bounds_days_and_hours():
    lo, hi = window_bounds(D0, D1)
    assert (lo, hi) == (
        datetime(2026, 10, 20, tzinfo=UTC),
        datetime(2026, 10, 22, tzinfo=UTC),
    )
    lo, hi = window_bounds(D1, D1, (6, 12))
    assert (lo, hi) == (
        datetime(2026, 10, 21, 6, tzinfo=UTC),
        datetime(2026, 10, 21, 12, tzinfo=UTC),
    )
    assert window_bounds(D1, D1, (0, 24))[1] == datetime(2026, 10, 22, tzinfo=UTC)


@pytest.mark.parametrize(
    "start,end,hours",
    [(D1, D0, None), (D0, D1, (0, 6)), (D0, D0, (6, 6)), (D0, D0, (-1, 5)), (D0, D0, (0, 25))],
)
def test_window_bounds_rejects_bad_input(start, end, hours):
    with pytest.raises(ValueError):
        window_bounds(start, end, hours)


def test_parse_hours():
    assert parse_hours("0-6") == (0, 6)


def keyed(df):
    return {(r.cert_key, r.fqdn): r.asDict() for r in df.collect()}


def test_running_a_day_in_hour_chunks_equals_whole_days(spark, bronze, norm):
    """Chia nhỏ theo giờ để chạy ít RAM không được đổi kết quả (MERGE hợp nhất theo khoá)."""
    reference = build_cert_domains(bronze, norm, D0, D3).cache()
    silver = spark.createDataFrame([], reference.schema)
    for day in (D0, D1, D2, D3):
        for hours in ((0, 7), (7, 18), (18, 24)):
            rows = compute_updates(bronze, silver, norm, day, day, hours)
            kept = silver.join(rows.select("cert_key", "fqdn"), ["cert_key", "fqdn"], "left_anti")
            out = kept.unionByName(rows)
            silver = spark.createDataFrame(out.collect(), out.schema)
    assert keyed(silver) == keyed(reference)


def test_fractional_hours_and_no_lookback_for_chunks(spark, bronze, norm):
    assert parse_hours("6-6.25") == (6.0, 6.25)
    lo, hi = window_bounds(D1, D1, (6, 6.25))
    assert hi - lo == timedelta(minutes=15)
    # lát cắt theo giờ chỉ đọc đúng khoảng của nó, không lùi 1 ngày như chạy theo ngày
    chunk = build_cert_domains(bronze, norm, D1, D1, (0, 24))
    day = build_cert_domains(bronze, norm, D1, D1)
    assert 0 < chunk.count() < day.count()  # ngày có thêm dòng đọc lùi từ ngày trước
