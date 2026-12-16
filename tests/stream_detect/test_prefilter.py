"""PREFILTER: không làm mất ca khớp thương hiệu, bỏ được tên không liên quan."""

import csv

from pyspark.sql import functions as F
from scamradar_core import Scorer, load_brands_text
from scamradar_core.brands import default_brands_path
from scamradar_core.domain import refang

from jobs.stream_detect.prefilter import build_prefilter_regex, prefilter_condition
from jobs.stream_detect.transform import score_names
from tests.stream_detect.conftest import ROOT

TEXT = default_brands_path().read_text(encoding="utf-8")


def _names():
    out = []
    for f in ("sample_domains", "benign_domains", "brand_mentions"):
        with (ROOT / "tests/scamradar_core" / f"{f}.csv").open() as fh:
            out += [refang(r["domain"]) for r in csv.DictReader(fh)]
    return sorted(set(out))


def _kept(spark, names):
    df = spark.createDataFrame([(n,) for n in names], "fqdn string")
    cond = prefilter_condition(F.col("fqdn"), build_prefilter_regex(TEXT))
    return {r.fqdn for r in df.where(cond).collect()}


def test_prefilter_keeps_every_brand_match(spark):
    names = _names()
    kept = _kept(spark, names)
    scorer = Scorer(load_brands_text(TEXT))
    lost = [n for n in names if scorer.score(n).brand_id and scorer.score(n).score > 0]
    assert [n for n in lost if n not in kept] == []


def test_prefilter_keeps_typo_and_homoglyph_and_drops_unrelated(spark):
    names = [
        "vietcombamk-login.top",  # typo
        "vi3tcombank.top",  # số giả chữ
        "vietcornbank.top",  # rn ~ m
        "xn--vitcombank-abc.com",  # IDN: luôn giữ
        "weather-forecast-daily.com",
        "pizza-delivery-rome.net",
    ]
    kept = _kept(spark, names)
    assert set(names[:4]) <= kept
    assert not kept & set(names[4:])


def test_score_names_with_prefilter_same_alerts_for_brand_names(spark):
    rows = [
        ("0" * 64, 1, "vietcombamk-login.top"),
        ("1" * 64, 2, "weather-forecast-daily.com"),
    ]
    df = spark.createDataFrame(rows, "sha256 string, seen_ts long, fqdn string").withColumn(
        "event_time", (F.col("seen_ts") / 1000).cast("timestamp")
    )
    bc = spark.sparkContext.broadcast(TEXT)
    off = {r.domain for r in score_names(df, bc, 0).collect()}
    on = {r.domain for r in score_names(df, bc, 0, build_prefilter_regex(TEXT)).collect()}
    assert "vietcombamk-login.top" in on
    assert on <= off
