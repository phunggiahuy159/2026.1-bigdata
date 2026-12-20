import re
from datetime import date

from pyspark.sql import functions as F

from jobs.batch_features import ddl_gold
from jobs.batch_features.gold import (
    PIVOT_COLUMNS,
    PIVOT_TLDS,
    brand_daily_rows,
    brand_pivot,
    brand_tld_pivot_rows,
    domain_history_rows,
    unpivot_counts,
    vn_daily_rows,
)
from jobs.batch_features.transforms import build_domain_features
from jobs.batch_silver.contract import ICEBERG_DIR

from .conftest import cert_row

D = date(2026, 12, 12)
HIST_SCHEMA = (
    "registered_domain string, history_date date, cert_count int, fqdn_count int, "
    "first_seen_ts timestamp, last_seen_ts timestamp, total_cert_count bigint"
)


def contract_sql(table):
    sql = (ICEBERG_DIR / f"{table}.sql").read_text(encoding="utf-8")
    body = "\n".join(ln for ln in sql.splitlines() if not ln.startswith("--"))
    return re.sub(r"\s+", " ", body).strip().rstrip(";").strip()


def test_ddl_matches_contract():
    for name, ddl in ddl_gold.TABLES.items():
        assert re.sub(r"\s+", " ", ddl).strip() == contract_sql(name)


def silver_rows():
    rows = []
    for i, (dom, tld, issuer) in enumerate(
        [
            ("vietcombank-fixture-a.top", "top", "CA One"),
            ("vietcombank-fixture-b.xyz", "xyz", "CA One"),
            ("vietcombank-fixture-c.top", "top", "CA Two"),
            ("fixture-shop.com.vn", "com.vn", "CA One"),
            ("fixture-store.vn", "vn", "CA Two"),
            ("fixture-plain.com", "com", "CA One"),
        ]
    ):
        for j in range(i % 3 + 1):
            rows.append(
                cert_row(f"k{i}{j}", dom, dom, f"2026-12-12 0{j}:00", tld=tld, issuer=issuer)
            )
    return rows


def test_domain_history_cumulative_and_rerunnable(spark, make_silver):
    silver = make_silver(
        [
            cert_row("o1", "fixture-h.com", "fixture-h.com", "2026-12-11 10:00"),
            cert_row("o2", "fixture-h.com", "fixture-h.com", "2026-12-11 11:00"),
            cert_row("n1", "fixture-h.com", "fixture-h.com", "2026-12-12 10:00"),
            cert_row("n2", "fixture-h.com", "fixture-h.com", "2026-12-12 11:00"),
            cert_row("n3", "a.fixture-h.com", "fixture-h.com", "2026-12-12 12:00"),
        ]
    )
    empty = spark.createDataFrame([], HIST_SCHEMA)
    d11 = domain_history_rows(silver, empty, date(2026, 12, 11))
    assert d11.first().total_cert_count == 2
    d12 = {r.history_date: r for r in domain_history_rows(silver, d11, D).collect()}[D]
    assert (d12.cert_count, d12.fqdn_count, d12.total_cert_count) == (3, 2, 5)
    assert str(d12.first_seen_ts) == "2026-12-11 10:00:00"
    # chạy lại ngày 12 khi bảng đã có dòng ngày 12: không cộng dồn hai lần
    both = d11.unionByName(domain_history_rows(silver, d11, D))
    again = domain_history_rows(silver, both, D).first()
    assert again.total_cert_count == 5


def test_brand_daily_vn_daily_and_pivot(spark, make_silver):
    silver = make_silver(silver_rows())
    feats = build_domain_features(silver, D).cache()
    hist = domain_history_rows(silver, spark.createDataFrame([], HIST_SCHEMA), D)
    brand = {r.brand_id: r for r in brand_daily_rows(feats, hist, D).collect()}
    assert set(brand) == {"vietcombank"}
    b = brand["vietcombank"]
    assert b.domain_count == 3 and b.new_domain_count == 3
    assert b.cert_count == 1 + 2 + 3
    assert b.top_tlds == {"top": 2, "xyz": 1}
    assert b.top_issuers == {"CA One": 3, "CA Two": 3}

    vn = {r.issuer_o: r for r in vn_daily_rows(feats, hist, D).collect()}
    assert set(vn) == {"CA One", "CA Two"}
    assert abs(sum(r.ca_share for r in vn.values()) - 1.0) < 1e-9
    assert (vn["CA One"].cert_count, vn["CA Two"].cert_count) == (1, 2)
    assert abs(vn["CA Two"].ca_share - 2 / 3) < 1e-9

    wide = brand_pivot(feats, "tld", ["top", "xyz"]).collect()
    assert [(r.brand_id, r["top"], r["xyz"]) for r in wide] == [("vietcombank", 2, 1)]
    long = {(r.brand_id, r.category): r.domain_count for r in unpivot_counts(
        brand_pivot(feats, "tld", ["top", "xyz", "vn"])).collect()}  # fmt: skip
    assert long == {("vietcombank", "top"): 2, ("vietcombank", "xyz"): 1}


def test_brand_tld_pivot_rows_fixed_columns_and_other(spark, make_silver):
    feats = build_domain_features(make_silver(silver_rows()), D).cache()
    rows = brand_tld_pivot_rows(feats, D)
    assert rows.columns == ["day", "brand_id", *PIVOT_COLUMNS]
    (r,) = rows.collect()
    assert (r.day, r.brand_id) == (D, "vietcombank")
    # fixture: 2 domain .top, 1 domain .xyz, không TLD nào ngoài danh sách
    assert (r.tld_top, r.tld_xyz, r.tld_com, r.tld_other) == (2, 1, 0, 0)
    assert "top" in PIVOT_TLDS


def test_brand_tld_pivot_other_bucket(spark, make_silver):
    feats = build_domain_features(make_silver(silver_rows()), D).cache()
    narrow = feats.withColumn("tld", F.when(F.col("tld") == "xyz", "zzz").otherwise(F.col("tld")))
    (r,) = brand_tld_pivot_rows(narrow, D).collect()
    assert (r.tld_top, r.tld_xyz, r.tld_other) == (2, 0, 1)


def test_brand_tld_pivot_ddl_columns_match_rows():
    ddl = re.sub(r"\s+", " ", ddl_gold.BRAND_TLD_PIVOT)
    assert "PARTITIONED BY (days(day))" in ddl
    for c in PIVOT_COLUMNS:
        assert f"{c} BIGINT NOT NULL" in ddl
    assert "gold.brand_tld_pivot" in ddl_gold.INTERNAL_TABLES
