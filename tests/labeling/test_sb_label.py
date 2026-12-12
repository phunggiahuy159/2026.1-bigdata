import csv

from labeling.safebrowsing import SafeBrowsingClient
from labeling.sb_label import FIELDS, label_rows, pick_benign_sample, pick_candidates


class Coll:
    def __init__(self, docs):
        self.docs = docs

    def find(self, query=None, proj=None):
        q = query or {}
        cap = q.get("batch.score", {}).get("$lte", 10**9)
        rows = [d for d in self.docs if d.get("batch", {}).get("score", 99) <= cap]
        return Cur(rows)


class Cur:
    def __init__(self, rows):
        self.rows = rows

    def sort(self, key, direction):
        self.rows = sorted(self.rows, key=lambda d: d[key], reverse=direction == -1)
        return self

    def limit(self, n):
        self.rows = self.rows[:n]
        return self

    def __iter__(self):
        return iter(self.rows)


def client(flagged: set[str]):
    def transport(url, body):
        hits = [e["url"] for e in body["threatInfo"]["threatEntries"] if e["url"][7:-1] in flagged]
        return 200, {"matches": [{"threatType": "SOCIAL_ENGINEERING", "threat": {"url": u}}
                                 for u in hits]}  # fmt: skip

    return SafeBrowsingClient("k", transport=transport, sleep=lambda s: None, clock=lambda: 0.0)


def test_candidates_distinct_newest_first_and_limited():
    alerts = Coll([{"domain": "a.example", "alert_ts": 1}, {"domain": "b.example", "alert_ts": 3},
                   {"domain": "a.example", "alert_ts": 2}])  # fmt: skip
    assert pick_candidates({"alerts": alerts}, 10) == ["b.example", "a.example"]
    assert pick_candidates({"alerts": alerts}, 1) == ["b.example"]


def test_benign_sample_excludes_candidates_and_is_reproducible():
    docs = Coll([{"_id": f"d{i}.example", "batch": {"score": 1}} for i in range(30)])
    db = {"domains": docs}
    a = pick_benign_sample(db, {"d0.example"}, 5)
    assert a == pick_benign_sample(db, {"d0.example"}, 5)
    assert "d0.example" not in a and len(a) == 5


def test_label_rows_candidate_vs_benign_sample(tmp_path):
    c = client({"bad.example"})
    cand = list(label_rows(c, ["bad.example", "unknown.example"], benign_sample=False, now_ms=1))
    assert [(r["domain"], r["label"], r["confidence"]) for r in cand] == [
        ("bad.example", "phishing", 1.0)
    ]
    ben = list(label_rows(c, ["ok.example", "bad.example"], benign_sample=True, now_ms=1))
    assert {(r["domain"], r["label"]) for r in ben} == {
        ("ok.example", "benign"),
        ("bad.example", "phishing"),
    }
    assert set(cand[0]) == set(FIELDS) and cand[0]["label_source"] == "safe_browsing"
    out = tmp_path / "x.csv"
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(cand)
    assert out.read_text().splitlines()[0] == ",".join(FIELDS)
