"""MongoRepository với database giả: kiểm truy vấn, sắp xếp, lọc, và chọn nguồn theo môi trường."""

import pytest

from serving.app.data import MongoRepository, SampleRepository, get_repository


class FakeCursor:
    def __init__(self, docs):
        self.docs = docs

    def sort(self, key, direction):
        def get(doc):
            value = doc
            for part in key.split("."):
                value = value.get(part) if isinstance(value, dict) else None
            return (value is not None, value)

        self.docs = sorted(self.docs, key=get, reverse=direction == -1)
        return self

    def limit(self, n):
        self.docs = self.docs[:n]
        return self

    def __iter__(self):
        return iter(self.docs)


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs
        self.queries = []

    def _match(self, doc, query):
        for field, cond in query.items():
            value = doc.get(field)
            if isinstance(cond, dict):
                if "$gte" in cond and not (value is not None and value >= cond["$gte"]):
                    return False
            elif value != cond:
                return False
        return True

    def find(self, query=None):
        self.queries.append(query or {})
        return FakeCursor([d for d in self.docs if self._match(d, query or {})])

    def find_one(self, query, sort=None, projection=None):
        cursor = self.find(query)
        if sort:
            field, direction = sort[0]
            cursor.sort(field, direction)
        return next(iter(cursor), None)

    def distinct(self, field):
        return sorted({d.get(field) for d in self.docs}, key=str)


class FakeDb(dict):
    def __getitem__(self, name):
        return super().__getitem__(name)


@pytest.fixture
def repo():
    sample = SampleRepository()
    db = FakeDb(
        alerts=FakeCollection(sample.alerts(limit=1000)[::-1]),
        domains=FakeCollection(sample.domains()),
        campaigns=FakeCollection(sample._load("campaigns")),
    )
    return MongoRepository(db), db


def test_alerts_are_newest_first_and_filtered(repo):
    r, db = repo
    alerts = r.alerts(min_score=80)
    assert alerts and all(a["score"] >= 80 for a in alerts)
    assert [a["alert_ts"] for a in alerts] == sorted((a["alert_ts"] for a in alerts), reverse=True)
    assert db["alerts"].queries[-1] == {"score": {"$gte": 80}}


def test_brand_filter_and_limit(repo):
    r, _ = repo
    rows = r.alerts(brand="bidv")
    assert rows and {a["brand_id"] for a in rows} == {"bidv"}
    assert len(r.alerts(limit=3)) == 3


def test_alert_and_domain_lookup(repo):
    r, _ = repo
    alert = r.alerts(limit=1)[0]
    assert r.alert(alert["_id"]) == alert
    assert r.alert("khong-co|1") is None
    assert r.domain(alert["domain"])["_id"] == alert["domain"]
    assert r.domain("khong-co.example") is None


def test_brands_exclude_empty_and_are_sorted(repo):
    r, db = repo
    db["alerts"].docs.append({"_id": "x|1", "domain": "x.example", "brand_id": None, "score": 1})
    brands = r.brands()
    assert brands == sorted(brands) and None not in brands and "bidv" in brands


def test_domains_sorted_by_speed_score_with_limit(repo):
    r, _ = repo
    docs = r.domains(limit=5)
    scores = [(d.get("speed") or {}).get("score", -1) for d in docs]
    assert len(docs) == 5 and scores == sorted(scores, reverse=True)


def test_get_repository_selects_source(monkeypatch):
    monkeypatch.delenv("SCAMRADAR_DATA", raising=False)
    monkeypatch.delenv("MONGODB_URI", raising=False)
    assert isinstance(get_repository(), SampleRepository)
    monkeypatch.setenv("SCAMRADAR_DATA", "mongo")
    with pytest.raises(RuntimeError, match="MONGODB_URI"):
        get_repository()
    monkeypatch.setenv("MONGODB_URI", "mongodb://u:p@localhost:1/scamradar")
    repo = get_repository()
    assert isinstance(repo, MongoRepository)
    monkeypatch.setenv("SCAMRADAR_DATA", "sample")
    assert isinstance(get_repository(), SampleRepository)


def test_campaigns_read_only_latest_run_date_largest_first(repo):
    r, db = repo
    got = r.campaigns()
    assert [c["_id"] for c in got] == ["c-sample-1", "c-sample-2"]
    assert db["campaigns"].queries[-1] == {"run_date": "2026-12-12"}
    assert [c["_id"] for c in r.campaigns(limit=1)] == ["c-sample-1"]


def test_campaigns_empty_collection():
    assert MongoRepository(FakeDb(campaigns=FakeCollection([]))).campaigns() == []


def test_labelled_first_puts_hand_labelled_alerts_on_top():
    docs = [
        {"_id": "new", "domain": "n.com", "score": 90, "alert_ts": 300},
        {"_id": "sus", "domain": "s.com", "score": 90, "alert_ts": 100, "label_rank": 1},
        {"_id": "phi", "domain": "p.com", "score": 90, "alert_ts": 50, "label_rank": 2},
        {"_id": "old", "domain": "o.com", "score": 90, "alert_ts": 10},
    ]
    r = MongoRepository(FakeDb(alerts=FakeCollection(docs), domains=FakeCollection([])))
    assert [a["_id"] for a in r.alerts()] == ["new", "sus", "phi", "old"]
    assert [a["_id"] for a in r.alerts(labelled_first=True)] == ["phi", "sus", "new", "old"]
    assert [a["_id"] for a in r.alerts(labelled_first=True, limit=2)] == ["phi", "sus"]


def test_domains_include_hand_labelled_ones_outside_the_top():
    docs = [
        {"_id": "top.com", "speed": {"score": 99}},
        {"_id": "lab.com", "speed": {"score": 10}, "label_rank": 2},
    ]
    r = MongoRepository(FakeDb(alerts=FakeCollection([]), domains=FakeCollection(docs)))
    assert {d["_id"] for d in r.domains(limit=1)} == {"top.com", "lab.com"}
