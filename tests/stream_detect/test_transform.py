from pyspark.sql import functions as F
from scamradar_core import load_brands

from jobs.stream_detect.transform import explode_names, parse_ct_raw, score_names
from tests.stream_detect.helpers import T0, fang, kafka_value, record, sha


def _brands_bc(spark):
    from scamradar_core.brands import default_brands_path

    return spark.sparkContext.broadcast(default_brands_path().read_text(encoding="utf-8"))


def _kafka(spark, values):
    return spark.createDataFrame([(v,) for v in values], "value binary")


def test_parse_drops_broken_records(spark):
    good = record("a", ["momo-khuyenmai[.]top"])
    no_names = {**record("b", ["x[.]com"]), "all_domains": []}
    bad_sha = {**record("c", ["x[.]com"]), "sha256": "XYZ"}
    df = _kafka(
        spark,
        [kafka_value(good), b"{khong phai json", kafka_value(no_names), kafka_value(bad_sha)],
    )
    rows = parse_ct_raw(df).collect()
    assert [r.sha256 for r in rows] == [sha("a")]
    assert rows[0].event_time.timestamp() * 1000 == T0


def test_explode_names_cleans_and_skips_ip(spark):
    rec = record("a", ["*.Momo-KhuyenMai[.]top", "momo-khuyenmai[.]top.", "1.2.3.4", "localhost"])
    df = parse_ct_raw(_kafka(spark, [kafka_value(rec)]))
    names = sorted(r.fqdn for r in explode_names(df).collect())
    assert names == ["momo-khuyenmai.top"]


def test_score_names_keeps_only_suspicious(spark):
    names = ["momo-khuyenmai[.]top", "www[.]momo[.]vn", "vietcombamk-login[.]xyz", "blog[.]example"]
    df = parse_ct_raw(_kafka(spark, [kafka_value(record("a", names))]))
    out = score_names(explode_names(df), _brands_bc(spark), min_score=40).collect()
    by = {r.fqdn: r for r in out}
    assert set(by) == {fang("momo-khuyenmai[.]top"), fang("vietcombamk-login[.]xyz")}
    assert by["momo-khuyenmai.top"].brand_id == "momo"
    assert by["momo-khuyenmai.top"].domain == "momo-khuyenmai.top"
    assert 40 <= by["momo-khuyenmai.top"].score <= 100
    assert by["momo-khuyenmai.top"].reasons


def test_udf_matches_library(spark):
    from scamradar_core import Scorer

    scorer = Scorer(load_brands())
    df = parse_ct_raw(_kafka(spark, [kafka_value(record("a", ["vietcombank-xacthuc[.]top"]))]))
    row = score_names(explode_names(df), _brands_bc(spark), 0).first()
    expect = scorer.score("vietcombank-xacthuc.top")
    assert (row.score, row.brand_id, list(row.reasons)) == (
        expect.score,
        expect.brand_id,
        list(expect.reasons),
    )


def test_score_cache_returns_same_result_and_can_be_disabled(monkeypatch):
    from scamradar_core.brands import default_brands_path

    from jobs.stream_detect import transform

    text = default_brands_path().read_text(encoding="utf-8")
    monkeypatch.setenv("SCORE_CACHE", "1")
    transform._SCORE_CACHE.clear()
    first = transform._score_cached(text, "vietcombamk-login.top")
    assert transform._SCORE_CACHE  # đã nhớ
    assert transform._score_cached(text, "vietcombamk-login.top") == first
    monkeypatch.setenv("SCORE_CACHE", "0")
    transform._SCORE_CACHE.clear()
    assert transform._score_cached(text, "vietcombamk-login.top") == first
    assert not transform._SCORE_CACHE  # tắt thì không nhớ
    assert first[1] >= 40


def test_scored_json_roundtrip(spark):
    from jobs.stream_detect.transform import (
        SCORED_COLUMNS,
        SCORED_SCHEMA,
        parse_scored,
        to_scored_records,
    )

    row = (
        "a" * 64,
        1_700_000_000_123,
        "x.momo-khuyenmai.top",
        "momo-khuyenmai.top",
        70,
        "momo",
        ["r1", "r2"],
    )
    scored = spark.createDataFrame([row], SCORED_SCHEMA).withColumn(
        "event_time", F.lit(0).cast("timestamp")
    )
    rec = to_scored_records(scored)
    assert rec.first().key == "momo-khuyenmai.top"
    back = parse_scored(rec.select(F.col("value").cast("binary").alias("value")), "5 minutes")
    out = back.collect()[0] if not back.isStreaming else None
    assert out is not None and back.columns == SCORED_COLUMNS
    assert out.reasons == ["r1", "r2"] and out.score == 70 and out.brand_id == "momo"
    assert out.event_time.timestamp() * 1000 == 1_700_000_000_123
