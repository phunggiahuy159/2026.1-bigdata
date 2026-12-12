from datetime import UTC, datetime

from jobs.stream_detect import sink

ROW = {
    "domain": "momo-khuyenmai.top",
    "brand_id": "momo",
    "score": 77,
    "reasons": ["brand_in_name", "risky_tld"],
    "fqdn": "momo-khuyenmai.top",
    "sha256": "0" * 64,
    "alert_type": "new_domain",
    "prev_score": None,
    "alert_ts": 1_760_000_000_000,
    "first_seen_ts": 1_759_999_000_000,
    "cert_count": 2,
    "rule_version": "core-0.1.0",
}


def test_alert_documents_follow_contract():
    alert, speed = sink.alert_documents(ROW)
    assert alert["_id"] == "momo-khuyenmai.top|1760000000000"
    assert alert["alert_ts"] == ROW["alert_ts"] and alert["brand_id"] == "momo"
    assert alert["created_at"] == datetime.fromtimestamp(1_760_000_000, tz=UTC)
    assert set(alert) <= {
        "_id", "domain", "brand_id", "score", "reasons", "fqdn", "alert_ts", "created_at"
    }  # fmt: skip
    assert set(speed) == {
        "score", "reasons", "first_seen_ts", "last_seen_ts", "cert_count", "rule_version",
        "updated_ts",
    }  # fmt: skip
    assert speed["updated_ts"] == ROW["alert_ts"]


def test_speed_update_guards_against_older_writes():
    _, speed = sink.alert_documents(ROW)
    (stage,) = sink.speed_update(speed, "momo")
    cond = stage["$set"]["speed"]["$cond"]
    assert cond[1] == speed and cond[2] == "$speed"
    assert {"$gte": [speed["updated_ts"], "$speed.updated_ts"]} in cond[0]["$or"]
    assert "brand_id" in stage["$set"]
    assert "brand_id" not in sink.speed_update(speed, None)[0]["$set"]


class FakeColl:
    def __init__(self):
        self.replaced, self.updated = [], []

    def replace_one(self, flt, doc, upsert=False):
        assert upsert and flt == {"_id": doc["_id"]}
        self.replaced.append(doc)

    def update_one(self, flt, pipeline, upsert=False):
        assert upsert and list(flt) == ["_id"]  # filter chỉ _id, tránh E11000
        self.updated.append((flt, pipeline))


def test_write_mongo_is_repeatable():
    db = {"alerts": FakeColl(), "domains": FakeColl()}
    assert sink.write_mongo([ROW, ROW], db) == 2
    assert db["alerts"].replaced[0] == db["alerts"].replaced[1]
    assert db["domains"].updated[0] == db["domains"].updated[1]


class FakePipe:
    def __init__(self, r):
        self.r, self.ops = r, []

    def __getattr__(self, name):
        def call(*a, **k):
            self.ops.append((name, a, k))
            return self

        return call

    def execute(self):
        self.r.log.extend(self.ops)
        self.ops = []


class FakeRedis:
    def __init__(self, hash_=None):
        self.log, self.hash = [], hash_ or {}

    def pipeline(self):
        return FakePipe(self)

    def hgetall(self, key):
        return self.hash


def test_write_top_uses_zadd_gt_and_ttl():
    r = FakeRedis()
    assert sink.write_top([ROW], r) == 1
    names = [op[0] for op in r.log]
    assert names == ["zadd", "hset", "expire", "expire"]
    assert r.log[0][2] == {"gt": True}
    assert r.log[2][1] == (sink.TOP_KEY, sink.TOP_TTL_S)


def test_trim_top_removes_only_stale():
    now = 10_000_000
    r = FakeRedis({"old.test": str(now - sink.TOP_WINDOW_MS - 1), "new.test": str(now)})
    assert sink.trim_top(r, now) == 1
    assert r.log[0] == ("zrem", (sink.TOP_KEY, "old.test"), {})


def test_write_counts_sets_absolute_value_with_ttl():
    r = FakeRedis()
    sink.write_counts([{"brand_id": "momo", "minute": "202610241137", "n": 5}], r)
    assert r.log == [("set", ("cnt:momo:202610241137", 5), {"ex": sink.COUNT_TTL_S})]
