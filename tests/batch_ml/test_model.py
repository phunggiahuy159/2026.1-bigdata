import random
from datetime import date, timedelta

import pytest

from jobs.batch_ml.model import (
    evaluate,
    feature_columns,
    fit_cv,
    time_split,
    with_derived,
)

SCHEMA = (
    "registered_domain string, feature_date date, y int, cert_cnt_1h int, cert_cnt_24h int, "
    "cert_cnt_7d int, subdomain_approx_cnt long, max_san_count int, max_label_count int, "
    "validity_days int, seen_age_days int, label_length int, hyphen_count int, digit_ratio double, "
    "label_entropy double, is_idn boolean, has_confusables boolean, risky_tld boolean, "
    "keyword_hits array<string>, brand_match_kind string, brand_distance int"
)


def make(spark, days=4, per_day=40):
    rnd = random.Random(1)
    rows = []
    for d in range(days):
        for i in range(per_day):
            bad = i % 2 == 0
            rows.append(
                (
                    f"d{d}-{i}.example",
                    date(2026, 12, 1) + timedelta(days=d),
                    int(bad),
                    rnd.randint(1, 3),
                    rnd.randint(1, 5),
                    rnd.randint(1, 9),
                    rnd.randint(1, 4),
                    rnd.randint(1, 4),
                    2,
                    90,
                    rnd.randint(0, 6),
                    rnd.randint(5, 20),
                    rnd.randint(2, 4) if bad else rnd.randint(0, 1),
                    rnd.random() * (0.4 if bad else 0.1),
                    rnd.uniform(3, 4) if bad else rnd.uniform(1.5, 3),
                    False,
                    False,
                    bad,
                    ["login"] if bad else [],
                    "exact" if bad else None,
                    None,
                )
            )
    return with_derived(spark.createDataFrame(rows, SCHEMA))


def test_time_split_uses_latest_days(spark):
    df = make(spark)
    train, test, dates, mode = time_split(df, test_dates=1)
    assert mode == "time" and dates == [date(2026, 12, 4)]
    assert (
        train.agg({"feature_date": "max"}).first()[0] < test.agg({"feature_date": "min"}).first()[0]
    )


def test_single_day_falls_back_to_disjoint_domain_hash_split(spark):
    train, test, _, mode = time_split(make(spark, days=1, per_day=100))
    assert mode == "domain_hash"
    a = {r[0] for r in train.select("registered_domain").collect()}
    b = {r[0] for r in test.select("registered_domain").collect()}
    assert a and b and not (a & b) and len(a) + len(b) == 100


def test_feature_sets():
    assert "risky_tld" in feature_columns("full")
    assert "risky_tld" not in feature_columns("no_rule_signals")
    with pytest.raises(ValueError):
        feature_columns("x")


@pytest.mark.parametrize("kind", ["lr", "gbt"])
def test_fit_and_evaluate(spark, kind):
    train, test, _, _ = time_split(make(spark))
    model = fit_cv(train, kind, "full", folds=2)
    m = evaluate(model, test, k=10)
    assert m["auc_roc"] > 0.9 and m["auc_pr"] > 0.9
    assert m["precision"] > 0.8 and m["recall"] > 0.8
    assert m["n_test"] == 40 and m["n_positive"] == 20
