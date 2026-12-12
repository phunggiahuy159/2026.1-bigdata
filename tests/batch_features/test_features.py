import re
from datetime import date

import pytest

from jobs.batch_features import ddl
from jobs.batch_features.transforms import OUTPUT_COLUMNS, build_domain_features
from jobs.batch_silver.contract import ICEBERG_DIR, table_columns

from .conftest import cert_row

DAY = date(2026, 12, 12)


def contract_sql(table):
    sql = (ICEBERG_DIR / f"{table}.sql").read_text(encoding="utf-8")
    body = "\n".join(ln for ln in sql.splitlines() if not ln.startswith("--"))
    return re.sub(r"\s+", " ", body).strip().rstrip(";").strip()


def run(make_silver, rows, day=DAY):
    df = build_domain_features(make_silver(rows), day)
    return {r.registered_domain: r.asDict() for r in df.collect()}


def test_ddl_matches_contract():
    assert re.sub(r"\s+", " ", ddl.CREATE_TABLE).strip() == contract_sql("silver.domain_features")


def test_output_columns_follow_contract():
    assert OUTPUT_COLUMNS == [c for c, _, _ in table_columns("silver.domain_features")]


def test_output_schema_types_follow_contract(make_silver):
    row = cert_row("k1", "a.fixture-x.com", "fixture-x.com", "2026-12-12 10:00", sub="a")
    df = build_domain_features(make_silver([row]), DAY)
    wanted = {name: typ for name, typ, _ in table_columns("silver.domain_features")}
    got = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    simple = {
        "INT": "int",
        "BIGINT": "bigint",
        "STRING": "string",
        "DATE": "date",
        "DOUBLE": "double",
        "BOOLEAN": "boolean",
        "ARRAY<STRING>": "array<string>",
    }
    assert got == {k: simple[v] for k, v in wanted.items()}


def test_window_counts_lag_and_first_seen(make_silver):
    rows = [
        # 7 ngày trước ngày D: ra khỏi cửa sổ 7 ngày (cuối ngày D - 6 là 2026-12-06 00:00)
        cert_row("old", "fixture-w.com", "fixture-w.com", "2026-12-05 12:00"),
        cert_row("c1", "fixture-w.com", "fixture-w.com", "2026-12-08 08:00"),
        cert_row("c2", "fixture-w.com", "fixture-w.com", "2026-12-12 09:00"),
        cert_row("c3", "fixture-w.com", "fixture-w.com", "2026-12-12 09:30"),
        cert_row("c4", "fixture-w.com", "fixture-w.com", "2026-12-12 15:00"),
    ]
    out = run(make_silver, rows)["fixture-w.com"]
    # "old" nằm ngoài khoảng đọc nên không tính
    assert out["cert_cnt_7d"] == 4  # c1..c4 trong 7 ngày kết thúc 15:00 ngày D
    assert out["cert_cnt_24h"] == 3  # c2, c3, c4 (c1 cách hơn 24 giờ)
    assert out["cert_cnt_1h"] == 2  # c2, c3 cách nhau 30 phút
    assert out["secs_since_prev_cert"] == 5.5 * 3600
    assert out["first_seen_date"] == date(2026, 12, 8)
    assert out["seen_age_days"] == 4
    assert out["feature_date"] == DAY


def test_first_cert_has_no_lag_and_age_zero(make_silver):
    out = run(make_silver, [cert_row("c1", "fixture-n.com", "fixture-n.com", "2026-12-12 01:00")])
    row = out["fixture-n.com"]
    assert row["secs_since_prev_cert"] is None
    assert row["cert_cnt_1h"] == row["cert_cnt_24h"] == row["cert_cnt_7d"] == 1
    assert row["seen_age_days"] == 0


def test_only_domains_with_cert_on_day_are_emitted(make_silver):
    rows = [
        cert_row("c1", "fixture-p.com", "fixture-p.com", "2026-12-10 10:00"),
        cert_row("c2", "fixture-q.com", "fixture-q.com", "2026-12-12 10:00"),
        cert_row("c3", "fixture-r.com", "fixture-r.com", "2026-12-13 00:00"),  # ngày sau
    ]
    assert set(run(make_silver, rows)) == {"fixture-q.com"}


def test_fqdns_of_one_cert_count_once_and_subdomains_are_counted(make_silver):
    rows = [
        cert_row("c1", "a.fixture-s.com", "fixture-s.com", "2026-12-12 10:00", sub="a", san=5),
        cert_row("c1", "b.fixture-s.com", "fixture-s.com", "2026-12-12 10:00", sub="b", san=5),
        cert_row("c1", "fixture-s.com", "fixture-s.com", "2026-12-12 10:00", san=5),
        cert_row("c2", "a.fixture-s.com", "fixture-s.com", "2026-12-12 11:00", sub="a", san=9),
    ]
    out = run(make_silver, rows)["fixture-s.com"]
    assert out["cert_cnt_24h"] == 2
    assert out["subdomain_approx_cnt"] == 2  # a, b
    assert out["max_san_count"] == 9
    assert out["max_label_count"] == 3  # a.fixture-s.com


def test_issuer_tld_validity(make_silver):
    rows = [
        cert_row("c1", "fixture-t.com.vn", "fixture-t.com.vn", "2026-12-12 08:00", tld="com.vn",
                 issuer="CA One", not_before="2026-12-12 08:00", not_after="2027-03-12 08:00"),
        cert_row("c2", "fixture-t.com.vn", "fixture-t.com.vn", "2026-12-12 09:00", tld="com.vn",
                 issuer="CA Two", not_before="2026-12-12 09:00", not_after="2026-12-19 09:00"),
    ]  # fmt: skip
    out = run(make_silver, rows)["fixture-t.com.vn"]
    assert out["issuer_o"] == "CA Two"  # cert cuối trong ngày
    assert out["tld"] == "com.vn"
    assert out["validity_days"] == 90


def test_brand_rank_within_brand(make_silver):
    counts = [
        ("vietcombank-fixture-a.top", 3),
        ("vietcombank-fixture-b.top", 1),
        ("vietcombank-fixture-c.top", 3),
        ("fixture-nobrand.top", 5),
    ]
    rows = [
        cert_row(f"k{i}{j}", dom, dom, f"2026-12-12 1{j}:00", tld="top")
        for i, (dom, n) in enumerate(counts)
        for j in range(n)
    ]
    out = run(make_silver, rows)
    assert out["vietcombank-fixture-a.top"]["brand_rank"] == 1
    assert out["vietcombank-fixture-c.top"]["brand_rank"] == 1  # rank() đồng hạng
    assert out["vietcombank-fixture-b.top"]["brand_rank"] == 3
    assert out["fixture-nobrand.top"]["brand_rank"] is None
    assert out["vietcombank-fixture-a.top"]["brands"] == ["vietcombank"]
    assert out["fixture-nobrand.top"]["brands"] == []


def test_lexical_columns_present(make_silver):
    rows = [cert_row("c1", "fixture-login-123.top", "fixture-login-123.top",
                     "2026-12-12 10:00", tld="top")]  # fmt: skip
    out = run(make_silver, rows)["fixture-login-123.top"]
    assert out["risky_tld"] is True
    assert out["keyword_hits"] == ["login"]
    assert out["hyphen_count"] == 2
    assert out["label_length"] == len("fixture-login-123")
    assert out["digit_ratio"] == pytest.approx(3 / 17)


def test_rerun_is_deterministic(make_silver):
    rows = [
        cert_row("c1", "fixture-d.com", "fixture-d.com", "2026-12-11 10:00"),
        cert_row("c2", "fixture-d.com", "fixture-d.com", "2026-12-12 10:00"),
    ]
    assert run(make_silver, rows) == run(make_silver, rows)
