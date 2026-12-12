from serving.app.mongo_indexes import apply_indexes


class FakeCollection:
    def __init__(self):
        self.calls = []

    def create_index(self, keys, **kwargs):
        self.calls.append((keys, kwargs))


class FakeDb(dict):
    def __missing__(self, name):
        self[name] = FakeCollection()
        return self[name]


def test_applies_every_contract_index_including_ttl_and_partial():
    db = FakeDb()
    created = apply_indexes(db)
    assert "alerts.recent_alerts" in created and "alerts.ttl_30d" in created
    ttl = next(c for c in db["alerts"].calls if c[1]["name"] == "ttl_30d")
    assert ttl[0] == [("created_at", 1)] and ttl[1]["expireAfterSeconds"] == 2592000
    campaign = next(c for c in db["domains"].calls if c[1]["name"] == "campaign")
    assert campaign[1]["partialFilterExpression"] == {"batch.campaign_id": {"$exists": True}}
    recent = next(c for c in db["alerts"].calls if c[1]["name"] == "recent_alerts")
    assert recent[0] == [("alert_ts", -1)]


def test_custom_spec_and_idempotent_calls():
    db = FakeDb()
    spec = {"x": [{"name": "i", "keys": {"a": 1, "b": -1}}]}
    assert apply_indexes(db, spec) == ["x.i"]
    assert apply_indexes(db, spec) == ["x.i"]
    assert db["x"].calls[0][0] == [("a", 1), ("b", -1)]
