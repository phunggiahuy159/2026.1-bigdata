"""Đọc Redis live của dashboard: khoá, MGET, top-N, dự phòng khi lỗi, trang feed không vỡ."""

from datetime import UTC, datetime

import pytest

from serving.app import live
from serving.app.views import live_brand_rows, live_top_rows
from tests.serving.test_app import run_page, shown_text

NOW = datetime(2026, 12, 21, 0, 2, 30, tzinfo=UTC)


class FakeRedis:
    def __init__(self, strings=None, zset=None):
        self.strings = strings or {}
        self.zset = zset or {}
        self.mget_calls = []

    def mget(self, keys):
        self.mget_calls.append(list(keys))
        return [self.strings.get(k) for k in keys]

    def zrevrange(self, key, start, stop, withscores=False):
        assert key == "top:suspicious:1h" and withscores
        ranked = sorted(self.zset.items(), key=lambda kv: -kv[1])
        return [(d, float(s)) for d, s in ranked[start : stop + 1]]


class Broken:
    def mget(self, keys):
        raise ConnectionError("down")

    def zrevrange(self, *a, **k):
        raise TimeoutError("slow")


def test_minute_keys_cross_midnight_and_count():
    keys = live.minute_keys("momo", NOW)
    assert len(keys) == 60
    assert keys[0] == "cnt:momo:202612210002"
    assert keys[2] == "cnt:momo:202612210000"
    assert keys[3] == "cnt:momo:202612202359"
    assert keys[-1] == "cnt:momo:202612202303"
    assert len(set(keys)) == 60


def test_minute_keys_converts_to_utc():
    from datetime import timedelta, timezone

    vn = NOW.astimezone(timezone(timedelta(hours=7)))
    assert live.minute_keys("momo", vn, 1) == ["cnt:momo:202612210002"]


def test_brand_counts_missing_keys_are_zero_and_sum():
    fake = FakeRedis({"cnt:momo:202612210002": "5", "cnt:momo:202612202359": "7"})
    totals = live.brand_counts(["momo", "vcb"], NOW, client=fake)
    assert totals == {"momo": 12, "vcb": 0}
    assert len(fake.mget_calls) == 1 and len(fake.mget_calls[0]) == 120


def test_brand_counts_ignores_garbage_value():
    fake = FakeRedis({"cnt:momo:202612210002": "abc", "cnt:momo:202612210001": "3"})
    assert live.brand_counts(["momo"], NOW, client=fake) == {"momo": 3}


def test_brand_counts_failure_and_empty():
    assert live.brand_counts(["momo"], NOW, client=Broken()) is None
    assert live.brand_counts([], NOW, client=Broken()) == {}


def test_top_suspicious_order_limit_and_defang():
    fake = FakeRedis(zset={"a-momo.com": 71, "b-vcb.vn": 95, "c.net": 40})
    top = live.top_suspicious(2, client=fake)
    assert top == [("b-vcb.vn", 95), ("a-momo.com", 71)]
    rows = live_top_rows(top)
    assert rows[0] == {"Domain": "hxxps://b-vcb[.]vn", "Điểm": 95}
    assert all("." not in r["Domain"].replace("[.]", "") for r in rows)


def test_top_suspicious_failure_gives_empty():
    assert live.top_suspicious(10, client=Broken()) == []


def test_brand_rows_drop_zero_and_sort():
    rows = live_brand_rows({"a": 0, "b": 2, "c": 9})
    assert [r["Thương hiệu"] for r in rows] == ["c", "b"]


def test_unset_env_or_sample_mode_never_builds_client(monkeypatch):
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.setenv("SCAMRADAR_DATA", "mongo")
    assert live.get_client() is None
    monkeypatch.setenv("REDIS_URL", "redis://x:1/0")
    monkeypatch.setenv("SCAMRADAR_DATA", "sample")
    monkeypatch.setattr(live, "_client", lambda url: pytest.fail("không được chạm Redis"))
    assert live.get_client() is None
    assert live.top_suspicious() == []
    assert live.brand_counts(["momo"]) is None


def test_bad_url_gives_none(monkeypatch):
    monkeypatch.setenv("SCAMRADAR_DATA", "mongo")
    monkeypatch.setenv("REDIS_URL", "not-a-url")
    assert live.get_client() is None


def test_unreachable_redis_gives_fallback(monkeypatch):
    monkeypatch.setenv("SCAMRADAR_DATA", "mongo")
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:1/0")
    assert live.top_suspicious() == []
    assert live.brand_counts(["momo"]) is None


def _mongo_feed_script(fake_top):
    from serving.app import live as live_mod
    from serving.app import pages

    saved = (live_mod.live_enabled, live_mod.top_suspicious, live_mod.brand_counts)
    live_mod.live_enabled = lambda: True
    live_mod.top_suspicious = lambda n=10, client=None: fake_top
    live_mod.brand_counts = lambda brands, now=None, client=None: {b: 3 for b in brands}
    try:
        pages.feed_page()
    finally:
        live_mod.live_enabled, live_mod.top_suspicious, live_mod.brand_counts = saved


def test_feed_page_shows_live_section_defanged():
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_function(
        _mongo_feed_script, args=([("evil-momo.com", 88)],), default_timeout=30
    ).run()
    assert not at.exception
    assert any("Live" in s.value for s in at.subheader)
    text = "\n".join(t.value.to_string() for t in at.dataframe)
    assert "hxxps://evil-momo[.]com" in text and "evil-momo.com" not in text


def test_feed_page_shows_muted_line_when_redis_empty():
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_function(_mongo_feed_script, args=([],), default_timeout=30).run()
    assert not at.exception
    assert any("chưa có" in c.value for c in at.caption)
    assert int(at.metric[0].value) > 0  # phần còn lại của trang giữ nguyên


def test_feed_page_without_redis_in_sample_mode_has_no_live_section():
    at = run_page("feed_page")
    assert not at.exception
    assert not any("Live" in s.value for s in at.subheader)
    assert not any("Redis" in t for t in shown_text(at))
