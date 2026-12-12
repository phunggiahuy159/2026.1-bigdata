from datetime import datetime

from jobs.batch_ml.autolabel import pick_best_label, rule_labels

NOW = datetime(2026, 12, 12, 8, 0)
COLS = (
    "registered_domain brand_id brand_match_kind is_official_domain risky_tld keyword_hits "
    "has_confusables is_idn hyphen_count label_entropy"
).split()


def row(domain, **kw):
    base = dict(
        brand_id=None, brand_match_kind=None, is_official_domain=False, risky_tld=False,
        keyword_hits=[], has_confusables=False, is_idn=False, hyphen_count=0, label_entropy=2.0,
    )  # fmt: skip
    base.update(kw)
    return (domain, *[base[c] for c in COLS[1:]])


def frame(spark, rows):
    return spark.createDataFrame(
        rows,
        "registered_domain string, brand_id string, brand_match_kind string, "
        "is_official_domain boolean, risky_tld boolean, keyword_hits array<string>, "
        "has_confusables boolean, is_idn boolean, hyphen_count int, label_entropy double",
    )


def labels(spark, rows):
    out = rule_labels(frame(spark, rows), NOW).collect()
    return {r.registered_domain: (r.label, r.label_source, r.confidence) for r in out}


def test_rules(spark):
    got = labels(
        spark,
        [
            row("official.example", brand_id="b", is_official_domain=True),
            row("fake-brand.example", brand_id="b", brand_match_kind="exact", risky_tld=True),
            row(
                "fake2.example",
                brand_id="b",
                brand_match_kind="fuzzy",
                risky_tld=True,
                keyword_hits=["login"],
            ),  # fmt: skip
            row("brand-only.example", brand_id="b", brand_match_kind="exact"),
            row("plain.example"),
            row("hyphens.example", hyphen_count=4),
            row("weird.example", keyword_hits=["login"]),
        ],
    )
    assert got["official.example"] == ("benign", "official", 1.0)
    assert got["fake-brand.example"] == ("phishing", "rule", 0.8)
    assert got["fake2.example"] == ("phishing", "rule", 0.9)
    assert got["plain.example"] == ("benign", "rule", 0.6)
    # chỉ có thương hiệu, cấu trúc lạ hoặc từ khoá lẻ: không đủ chắc nên không gán
    assert "brand-only.example" not in got
    assert "hyphens.example" not in got
    assert "weird.example" not in got


def test_one_label_per_domain_across_days(spark):
    rows = [
        row("a.example", brand_id="b", brand_match_kind="exact", risky_tld=True),
        row("a.example"),
    ]
    out = rule_labels(frame(spark, rows), NOW).collect()
    assert [(r.registered_domain, r.label) for r in out] == [("a.example", "phishing")]


def test_pick_best_label_priority(spark):
    df = spark.createDataFrame(
        [
            ("a.example", "benign", "rule", NOW, 0.6),
            ("a.example", "phishing", "safe_browsing", NOW, 1.0),
            ("b.example", "benign", "tranco", NOW, 0.5),
            ("b.example", "phishing", "manual", NOW, 1.0),
        ],
        "registered_domain string, label string, label_source string, labeled_ts timestamp, "
        "confidence double",
    )
    got = {r.registered_domain: r.label_source for r in pick_best_label(df).collect()}
    assert got == {"a.example": "safe_browsing", "b.example": "manual"}
