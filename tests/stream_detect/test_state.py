import pandas as pd

from jobs.stream_detect.state import ALERT_COLUMNS, make_detect


class FakeState:
    def __init__(self, value=None, timed_out=False, watermark=0):
        self.value, self.hasTimedOut, self.wm = value, timed_out, watermark
        self.removed, self.timeout = False, None

    @property
    def exists(self):
        return self.value is not None

    @property
    def get(self):
        return self.value

    def update(self, v):
        self.value = v

    def remove(self):
        self.value, self.removed = None, True

    def setTimeoutTimestamp(self, ms):
        self.timeout = ms

    def getCurrentWatermarkMs(self):
        return self.wm


def rows(*specs):
    return pd.DataFrame(
        [
            {
                "sha256": f"s{ts}",
                "seen_ts": ts,
                "fqdn": "a.test",
                "domain": "a.test",
                "score": sc,
                "brand_id": "momo",
                "reasons": ["r"],
            }
            for ts, sc in specs
        ]
    )


def run(detect, state, df):
    out = pd.concat(list(detect(("a.test",), iter([df]), state)))
    return out


def test_new_domain_then_only_when_score_rises():
    detect, st = make_detect("v1", ttl_ms=1000), FakeState()
    out = run(detect, st, rows((100, 50), (200, 60)))
    assert list(out.columns) == ALERT_COLUMNS
    a = out.iloc[0]
    assert (a.alert_type, a.score, a.first_seen_ts, a.cert_count, a.alert_ts) == (
        "new_domain",
        60,
        100,
        2,
        200,
    )
    assert pd.isna(a.prev_score)
    assert run(detect, st, rows((300, 60), (310, 40))).empty  # không tăng: im lặng
    up = run(detect, st, rows((400, 75))).iloc[0]
    assert (up.alert_type, up.score, up.prev_score, up.cert_count, up.first_seen_ts) == (
        "score_increase",
        75,
        60,
        5,
        100,
    )


def test_timeout_removes_state():
    st = FakeState(value=(1, 3, 50), timed_out=True)
    out = run(make_detect("v1"), st, rows())
    assert out.empty and st.removed


def test_timeout_is_set_from_event_time():
    detect, st = make_detect("v1", ttl_ms=1000), FakeState(watermark=5000)
    run(detect, st, rows((100, 50)))
    assert st.timeout == 6000
