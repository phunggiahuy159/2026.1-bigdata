import re

from serving.app.data import SampleRepository, effective
from serving.app.views import (
    alert_detail,
    alert_options,
    domain_detail,
    domain_options,
    feed_rows,
    vn_rows,
)

REPO = SampleRepository()
RAW_DOMAINS = {d["_id"] for d in REPO.domains()}


def flatten(obj):
    if isinstance(obj, dict):
        for v in obj.values():
            yield from flatten(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from flatten(v)
    else:
        yield str(obj)


def test_feed_filters_by_score_and_brand():
    rows = feed_rows(REPO.alerts(), min_score=80)
    assert rows and all(r["Điểm"] >= 80 for r in rows)
    rows = feed_rows(REPO.alerts(), brand="bidv")
    assert rows and all(r["Thương hiệu"] == "bidv" for r in rows)


def test_nothing_shown_contains_raw_domain_or_scheme():
    outputs = [
        feed_rows(REPO.alerts()),
        vn_rows(REPO.domains()),
        list(domain_options(REPO.domains())),
        [domain_detail(d) for d in REPO.domains()],
    ]
    for text in flatten(outputs):
        for domain in RAW_DOMAINS:
            assert domain not in text
        assert not re.search(r"https?://", text)


def test_domain_options_sorted_by_effective_score_and_map_back():
    options = domain_options(REPO.domains())
    assert set(options.values()) == RAW_DOMAINS
    assert all(label.startswith("hxxps://") for label in options)
    assert options[next(iter(options))] == "bank-demo-xacthuc.vn"


def test_vn_page_lists_only_vn_domains():
    rows = vn_rows(REPO.domains())
    assert rows and all(r["Domain"].endswith("[.]vn") for r in rows)
    assert [r["Điểm"] for r in rows] == sorted((r["Điểm"] for r in rows), reverse=True)


def test_detail_without_batch_marks_unscored():
    doc = next(d for d in REPO.domains() if d["_id"] == "xn--demo-bidv-9xa.net")
    detail = domain_detail(doc)
    assert detail["source"] == "speed" and detail["batch_score"] is None
    assert detail["enrichment"]["ips"] == []


BATCH_ONLY = next(d for d in REPO.domains() if d["_id"] == "batch-only-demo.vn")
EMPTY = {"_id": "empty.example"}


def test_batch_only_document_does_not_crash_any_view():
    assert "speed" not in BATCH_ONLY
    detail = domain_detail(BATCH_ONLY)
    assert detail["source"] == "batch" and detail["score"] == 70
    assert detail["speed_score"] is None and detail["first_seen"] == ""
    assert any(r["Nguồn điểm"] == "batch" for r in vn_rows([BATCH_ONLY]))
    assert len(domain_options([BATCH_ONLY])) == 1


def test_document_with_only_id_is_handled():
    assert effective(EMPTY) == (0, [], "none")
    detail = domain_detail(EMPTY)
    assert detail["source"] == "none" and detail["batch_score"] is None
    assert detail["enrichment"]["ips"] == []
    assert len(domain_options([EMPTY])) == 1


def test_speed_only_document_has_no_batch_score():
    doc = {"_id": "speed-only.example", "speed": {"score": 40, "reasons": ["x"], "updated_ts": 1}}
    detail = domain_detail(doc)
    assert detail["source"] == "speed" and detail["batch_score"] is None
    assert detail["first_seen"] == ""


def test_enrichment_values_are_defanged():
    doc = {
        "_id": "x.example",
        "batch": {
            "score": 80,
            "reasons": ["see https://evil.example/login"],
            "enrichment": {
                "a_records": ["192.0.2.7"],
                "aaaa_records": ["2001:db8::7"],
                "ns_records": ["ns1.evil.example", "ns2.evil.example"],
                "asn_org": ["Evil-Host.example LLC"],
            },
        },
    }
    detail = domain_detail(doc)
    assert detail["enrichment"]["ips"] == ["192[.]0[.]2[.]7", "2001:db8::7"]
    assert detail["enrichment"]["nameservers"] == ["ns1[.]evil[.]example", "ns2[.]evil[.]example"]
    assert detail["enrichment"]["asn_org"] == ["Evil-Host[.]example LLC"]
    assert detail["reasons"] == ["see hxxps://evil[.]example/login"]


def test_sample_enrichment_never_leaks_raw_ips_or_nameservers():
    raw = set()
    for doc in REPO.domains():
        enrichment = (doc.get("batch") or {}).get("enrichment") or {}
        raw |= set(enrichment.get("a_records", []) + enrichment.get("ns_records", []))
    assert raw
    shown = list(flatten([domain_detail(d) for d in REPO.domains()]))
    for value in raw:
        assert all(value not in text for text in shown), value


def test_alert_detail_is_defanged_and_carries_effective_score():
    alert = next(a for a in REPO.alerts() if a["domain"] == "bank-demo-xacthuc.vn")
    doc = next(d for d in REPO.domains() if d["_id"] == alert["domain"])
    detail = alert_detail(alert, doc)
    assert detail["domain"] == "hxxps://bank-demo-xacthuc[.]vn"
    assert detail["fqdn"].startswith("hxxps://") and "bank-demo-xacthuc.vn" not in detail["fqdn"]
    assert detail["effective"] == {"score": 95, "source": "batch"}
    assert alert_detail(alert)["effective"] is None


def test_alert_options_map_back_to_ids_and_hide_raw_domain():
    alerts = REPO.alerts()
    options = alert_options(alerts)
    assert set(options.values()) == {a["_id"] for a in alerts}
    assert all("[.]" in label and "hxxps://" in label for label in options)


def test_merge_rows_batch_overrides_speed_and_reports_difference():
    from serving.app.views import merge_rows, merge_status

    both = {"_id": "a.example", "speed": {"score": 40, "reasons": []},
            "batch": {"score": 90, "reasons": [], "model_version": "v1"}}  # fmt: skip
    speed = {"_id": "b.example", "speed": {"score": 70, "reasons": []}}
    batch = {"_id": "c.example", "batch": {"score": 10, "reasons": [], "model_version": "v1"}}
    assert [merge_status(d) for d in (both, speed, batch, {"_id": "d.example"})] == [
        "both", "speed_only", "batch_only", "none",
    ]  # fmt: skip
    rows = merge_rows([both, speed, batch])
    assert [r["Hiệu lực"] for r in rows] == [90, 70, 10]
    assert rows[0]["Chênh (batch - speed)"] == 50 and rows[1]["Chênh (batch - speed)"] is None
    assert all(r["Domain"].startswith("a[.]") or "[.]" in r["Domain"] for r in rows)
    assert [r["Nguồn"] for r in merge_rows([both, speed], status="speed_only")] == ["speed"]


def test_campaign_views_defang_everything():
    from serving.app.views import campaign_detail, campaign_rows

    c = {"_id": "c1", "run_date": "2026-12-12", "domain_count": 1, "domains": ["abc.example"],
         "brands": ["acb"], "shared_ips": ["192.0.2.1"], "shared_nameservers": ["ns.abc.example"],
         "asns": [64500], "hub_node": "192.0.2.1", "hub_rank": 0.5,
         "first_seen_ts": None, "last_seen_ts": None}  # fmt: skip
    d = campaign_detail(c)
    assert d["domains"] == ["hxxps://abc[.]example"] and d["shared_ips"] == ["192[.]0[.]2[.]1"]
    assert d["shared_nameservers"] == ["ns[.]abc[.]example"]
    assert campaign_rows([c])[0]["Hạ tầng trung tâm"] == "192[.]0[.]2[.]1"


def test_feed_rows_show_hand_label_and_domain_options_put_labelled_first():
    from serving.app.views import domain_options, feed_rows

    rows = feed_rows(
        [
            {
                "alert_ts": 1,
                "domain": "a.com",
                "score": 90,
                "reasons": [],
                "manual_label": "phishing",
            },
            {"alert_ts": 2, "domain": "b.com", "score": 90, "reasons": []},
        ]
    )
    assert [r["Nhãn tay"] for r in rows] == ["phishing", ""]
    options = domain_options(
        [
            {"_id": "hi.com", "speed": {"score": 99, "reasons": []}},
            {"_id": "lab.com", "speed": {"score": 40, "reasons": []}, "label_rank": 2},
        ]
    )
    assert list(options.values()) == ["lab.com", "hi.com"]
