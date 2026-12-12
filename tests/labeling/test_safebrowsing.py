import pytest

from labeling.safebrowsing import (
    ENV_KEY,
    MAX_ENTRIES_PER_REQUEST,
    SafeBrowsingClient,
    SafeBrowsingError,
)


class FakeTransport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, url, body):
        self.calls.append((url, body))
        return self.responses.pop(0)


def make(transport, **kw):
    return SafeBrowsingClient("k", transport=transport, sleep=lambda s: None, **kw)


def test_missing_key_raises(monkeypatch):
    monkeypatch.delenv(ENV_KEY, raising=False)
    with pytest.raises(SafeBrowsingError, match=ENV_KEY):
        SafeBrowsingClient()


def test_key_from_env(monkeypatch):
    monkeypatch.setenv(ENV_KEY, "abc")
    t = FakeTransport([(200, {})])
    SafeBrowsingClient(transport=t, sleep=lambda s: None).check(["a.example"])
    assert t.calls[0][0].endswith("key=abc")


def test_flags_matches_and_keeps_order():
    t = FakeTransport(
        [
            (
                200,
                {
                    "matches": [
                        {"threatType": "SOCIAL_ENGINEERING", "threat": {"url": "bad.example"}}
                    ]
                },
            )
        ]
    )
    out = make(t).check(["ok.example", "BAD.example", "ok.example"])
    assert [(v.domain, v.flagged, v.threats) for v in out] == [
        ("ok.example", False, ()),
        ("bad.example", True, ("SOCIAL_ENGINEERING",)),
    ]


def test_batches_over_limit():
    n = MAX_ENTRIES_PER_REQUEST + 1
    t = FakeTransport([(200, {}), (200, {})])
    out = make(t).check(f"d{i}.example" for i in range(n))
    assert len(out) == n and len(t.calls) == 2
    assert len(t.calls[0][1]["threatInfo"]["threatEntries"]) == MAX_ENTRIES_PER_REQUEST


def test_retries_on_429_with_backoff():
    sleeps = []
    t = FakeTransport([(429, {}), (200, {})])
    c = SafeBrowsingClient("k", transport=t, sleep=sleeps.append, min_interval=0)
    c.check(["a.example"])
    assert len(t.calls) == 2 and 1 in sleeps


def test_error_does_not_leak_key():
    t = FakeTransport([(403, {})])
    c = SafeBrowsingClient("secret-key-123", transport=t, sleep=lambda s: None)
    with pytest.raises(SafeBrowsingError) as e:
        c.check(["a.example"])
    assert "secret-key-123" not in str(e.value) and "403" in str(e.value)


def test_rate_limit_spaces_calls():
    now = [0.0]
    sleeps = []
    t = FakeTransport([(200, {}), (200, {})])
    c = SafeBrowsingClient(
        "k", transport=t, min_interval=2.0, sleep=sleeps.append, clock=lambda: now[0]
    )
    c.check(["a.example"])
    c._last_call = 0.0
    now[0] = 0.5
    c.check(["b.example"])
    assert sleeps == [1.5]


def test_lookup_url_goes_to_api_body_only_and_matches_map_back_by_host():
    from labeling.safebrowsing import SafeBrowsingClient, lookup_url

    assert lookup_url("abc.example") == "http://abc.example/"
    seen = {}

    def transport(url, body):
        seen["urls"] = [e["url"] for e in body["threatInfo"]["threatEntries"]]
        return 200, {"matches": [{"threatType": "SOCIAL_ENGINEERING",
                                  "threat": {"url": "http://bad.example/"}}]}  # fmt: skip

    c = SafeBrowsingClient("k", transport=transport, sleep=lambda s: None)
    out = c.check(["bad.example", "ok.example"])
    assert seen["urls"] == ["http://bad.example/", "http://ok.example/"]
    assert [(v.domain, v.flagged, v.is_phishing) for v in out] == [
        ("bad.example", True, True),
        ("ok.example", False, False),
    ]


def test_network_error_is_retried_not_fatal():
    from labeling.safebrowsing import SafeBrowsingClient

    calls = []

    def transport(url, body):
        calls.append(1)
        return (0, {}) if len(calls) < 3 else (200, {})

    c = SafeBrowsingClient("k", transport=transport, sleep=lambda s: None, clock=lambda: 0.0)
    assert [v.flagged for v in c.check(["a.example"])] == [False]
    assert len(calls) == 3


def test_only_social_engineering_and_malware_count_as_phishing():
    from labeling.safebrowsing import Verdict

    assert Verdict("a", True, ("SOCIAL_ENGINEERING",)).is_phishing
    assert Verdict("a", True, ("UNWANTED_SOFTWARE",)).is_phishing is False
    assert Verdict("a", False).is_phishing is False
