import re
from datetime import date, datetime

from jobs.batch_graph import ddl
from jobs.batch_graph.transforms import (
    assemble_campaigns,
    components_and_rank,
    infra_edges,
    prune_edges,
    token_edges,
)
from jobs.batch_silver.contract import ICEBERG_DIR

from .conftest import needs_graphframes

RUN = date(2026, 12, 12)
ENR_SCHEMA = (
    "registered_domain string, lookup_ts timestamp, a_records array<string>, "
    "aaaa_records array<string>, ns_records array<string>, asn array<bigint>, "
    "asn_org array<string>, country array<string>, dns_status string"
)


def enr(domain, ts, a=(), ns=(), asn=(), status="ok", aaaa=()):
    return (
        domain,
        datetime.fromisoformat(ts),
        list(a),
        list(aaaa),
        list(ns),
        list(asn),
        [],
        [],
        status,
    )


def pairs(df):
    return sorted((r.src, r.dst) for r in df.collect())


def test_ddl_matches_contract():
    sql = (ICEBERG_DIR / "gold.campaigns.sql").read_text(encoding="utf-8")
    body = "\n".join(ln for ln in sql.splitlines() if not ln.startswith("--"))
    want = re.sub(r"\s+", " ", body).strip().rstrip(";").strip()
    assert re.sub(r"\s+", " ", ddl.CREATE_TABLE).strip() == want


def test_infra_edges_use_latest_ok_lookup(spark):
    df = spark.createDataFrame(
        [
            enr("fixture-a.com", "2026-12-10 00:00", a=["198.51.100.1"], ns=["old.ns"]),
            enr(
                "fixture-a.com",
                "2026-12-12 00:00",
                a=["198.51.100.2"],
                ns=["NS1.Fixture.test"],
                asn=[64500],
            ),
            enr("fixture-a.com", "2026-12-12 05:00", a=["203.0.113.9"], status="timeout"),
            enr("fixture-b.com", "2026-12-12 00:00", aaaa=["2001:db8::1"], ns=[""]),
        ],
        ENR_SCHEMA,
    )
    assert pairs(infra_edges(df)) == [
        ("fixture-a.com", "asn:64500"),
        ("fixture-a.com", "ip:198.51.100.2"),
        ("fixture-a.com", "ns:ns1.fixture.test"),
        ("fixture-b.com", "ip:2001:db8::1"),
    ]


def test_prune_drops_unshared_and_hub_nodes(spark):
    rows = (
        [("d1", "ns:solo")]
        + [(f"d{i}", "ns:big") for i in range(1, 6)]
        + [("d1", "ip:x"), ("d2", "ip:x")]
    )
    edges = spark.createDataFrame(rows, "src string, dst string")
    assert {r.dst for r in prune_edges(edges, max_degree=3).collect()} == {"ip:x"}
    assert {r.dst for r in prune_edges(edges, max_degree=10).collect()} == {"ip:x", "ns:big"}


def test_token_edges_group_same_brand_ca_day(spark):
    schema = (
        "registered_domain string, brand_id string, is_official_domain boolean, "
        "issuer_o string, first_seen_date date"
    )
    d = date(2026, 12, 12)
    df = spark.createDataFrame(
        [
            ("fixture-a.top", "vietcombank", False, "CA One", d),
            ("fixture-b.top", "vietcombank", False, "CA One", d),
            ("fixture-c.top", "vietcombank", False, "CA Two", d),
            ("vietcombank.com.vn", "vietcombank", True, "CA One", d),
            ("fixture-plain.com", None, False, "CA One", d),
        ],
        schema,
    )
    out = pairs(token_edges(df))
    assert [s for s, _ in out] == ["fixture-a.top", "fixture-b.top", "fixture-c.top"]
    assert out[0][1] == out[1][1] != out[2][1]


def graph_fixture(spark):
    edges = spark.createDataFrame(
        [
            ("fixture-a.top", "ns:ns1.fixture.test"), ("fixture-b.top", "ns:ns1.fixture.test"),
            ("fixture-b.top", "ip:198.51.100.7"), ("fixture-c.top", "ip:198.51.100.7"),
            ("fixture-d.top", "asn:64500"), ("fixture-e.top", "asn:64500"),  # chỉ 2 domain
            ("fixture-x.top", "ip:198.51.100.8"), ("fixture-y.top", "ip:198.51.100.8"),
            ("fixture-y.top", "ns:ns2.fixture.test"), ("fixture-z.top", "ns:ns2.fixture.test"),
            ("fixture-w.top", "ns:ns2.fixture.test"),
        ],
        "src string, dst string",
    )  # fmt: skip
    info = spark.createDataFrame(
        [(d, ["vietcombank"], datetime(2026, 12, 10), datetime(2026, 12, 12)) for d in
         ["fixture-a.top", "fixture-b.top", "fixture-c.top"]]
        + [(d, None, datetime(2026, 12, 11), datetime(2026, 12, 12)) for d in
           ["fixture-x.top", "fixture-y.top", "fixture-z.top", "fixture-w.top",
            "fixture-d.top", "fixture-e.top"]],
        "registered_domain string, brands array<string>, "
        "first_seen_ts timestamp, last_seen_ts timestamp",
    )  # fmt: skip
    return edges, info


@needs_graphframes
def test_campaigns_from_components(spark, tmp_path):
    edges, info = graph_fixture(spark)
    ranked = components_and_rank(edges, str(tmp_path / "ckpt"))
    out = {r.domains[0]: r for r in assemble_campaigns(ranked, edges, info, RUN, 3).collect()}
    assert set(out) == {"fixture-a.top", "fixture-w.top"}  # d, e chỉ 2 domain nên bị loại
    a = out["fixture-a.top"]
    assert a.domains == ["fixture-a.top", "fixture-b.top", "fixture-c.top"]
    assert a.domain_count == 3 and a.brands == ["vietcombank"]
    assert a.shared_ips == ["198.51.100.7"] and a.shared_nameservers == ["ns1.fixture.test"]
    assert a.hub_node in {"ip:198.51.100.7", "ns:ns1.fixture.test"}
    assert a.first_seen_ts == datetime(2026, 12, 10) and a.run_date == RUN
    w = out["fixture-w.top"]
    assert w.domain_count == 4 and w.shared_nameservers == ["ns2.fixture.test"]
    assert w.hub_node == "ns:ns2.fixture.test"  # nút bậc cao nhất xếp hạng PageRank cao nhất
    assert len(a.campaign_id) == 16 and a.campaign_id != w.campaign_id


@needs_graphframes
def test_campaign_id_is_stable_across_runs(spark, tmp_path):
    edges, info = graph_fixture(spark)
    first = assemble_campaigns(components_and_rank(edges, str(tmp_path / "c1")), edges, info, RUN)
    second = assemble_campaigns(components_and_rank(edges, str(tmp_path / "c2")), edges, info, RUN)
    assert sorted(r.campaign_id for r in first.collect()) == sorted(
        r.campaign_id for r in second.collect()
    )
