"""Chạy cả chuỗi streaming trên nguồn file (thay Kafka) với trigger availableNow, sink bộ nhớ."""

import json
from datetime import UTC

from jobs.stream_detect.job import counts_stream
from jobs.stream_detect.state import track_domains
from jobs.stream_detect.transform import dedupe_certs, explode_names, parse_ct_raw, score_names
from tests.stream_detect.helpers import T0, record

MIN = 60_000


def _source(spark, tmp_path, records):
    d = tmp_path / "in"
    d.mkdir()
    (d / "a.json").write_text("\n".join(json.dumps(r) for r in records))
    return spark.readStream.text(str(d))  # cột `value` như nguồn Kafka


def _scored(spark, tmp_path, records):
    from scamradar_core.brands import default_brands_path

    bc = spark.sparkContext.broadcast(default_brands_path().read_text(encoding="utf-8"))
    certs = dedupe_certs(parse_ct_raw(_source(spark, tmp_path, records)), "5 minutes")
    return score_names(explode_names(certs), bc, 40)


def _run(df, tmp_path, name, collect):
    q = (
        df.writeStream.outputMode("update")
        .foreachBatch(lambda b, i: collect.extend(r.asDict() for r in b.collect()))
        .option("checkpointLocation", str(tmp_path / f"ck_{name}"))
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination(120)


def test_alerts_dedupe_and_only_when_new_or_higher(spark, tmp_path):
    records = [
        record("c1", ["momo-khuyenmai[.]top"], T0),
        record("c1", ["momo-khuyenmai[.]top"], T0 + 1000, "PrecertLogEntry"),  # trùng sha256
        record("c2", ["www[.]momo-khuyenmai[.]top"], T0 + 2 * MIN),  # cùng domain gốc
        record("c3", ["vietcombamk-login[.]xyz", "www[.]momo[.]vn"], T0 + 3 * MIN),
    ]
    out = []
    alerts = track_domains(_scored(spark, tmp_path, records), "test-1", 3_600_000)
    _run(alerts, tmp_path, "alerts", out)
    by = {a["domain"]: a for a in out}
    assert set(by) == {"momo-khuyenmai.top", "vietcombamk-login.xyz"}
    assert all(a["alert_type"] == "new_domain" and a["rule_version"] == "test-1" for a in out)
    momo = by["momo-khuyenmai.top"]
    assert momo["brand_id"] == "momo" and momo["first_seen_ts"] == T0
    assert 40 <= momo["score"] <= 100 and momo["reasons"]
    assert len(out) == 2  # c2 không tăng điểm nên không có cảnh báo thứ hai


def test_counts_per_brand_and_minute(spark, tmp_path):
    records = [
        record("c1", ["momo-khuyenmai[.]top"], T0),
        record("c1", ["momo-khuyenmai[.]top"], T0 + 500),  # trùng
        record("c2", ["momo-xacthuc[.]top", "momo-login[.]top"], T0 + 10_000),  # 1 chứng chỉ
        record("c3", ["momo-uudai[.]top"], T0 + MIN + 5_000),
    ]
    out = []
    _run(counts_stream(_scored(spark, tmp_path, records)), tmp_path, "counts", out)
    got = {(r["brand_id"], r["minute"]): r["n"] for r in out}
    first = T0 // MIN * MIN
    from datetime import datetime

    fmt = lambda ms: datetime.fromtimestamp(ms / 1000, tz=UTC).strftime("%Y%m%d%H%M")  # noqa: E731
    assert got == {("momo", fmt(first)): 2, ("momo", fmt(first + MIN)): 1}
