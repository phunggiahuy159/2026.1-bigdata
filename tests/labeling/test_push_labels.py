from labeling.push_labels import LABELS, label_updates, push, refang


def test_refang():
    assert refang(" abc[.]com[.]vn ") == "abc.com.vn"


def test_label_updates_ranks_and_skips_unknown():
    rows = [
        {"domain": "a[.]com", "label": "phishing"},
        {"domain": "b[.]com", "label": "suspicious"},
        {"domain": "c[.]com", "label": "clean"},
        {"domain": "d[.]com", "label": "?"},
    ]
    assert label_updates(rows) == {
        "a.com": {"manual_label": "phishing", "label_rank": 2},
        "b.com": {"manual_label": "suspicious", "label_rank": 1},
        "c.com": {"manual_label": "clean", "label_rank": 0},
    }


def test_labels_file_has_the_reviewed_sample():
    import csv

    with LABELS.open(encoding="utf-8") as f:
        updates = label_updates(list(csv.DictReader(f)))
    assert len(updates) == 200
    assert sum(u["label_rank"] == 2 for u in updates.values()) == 31


class _Result:
    def __init__(self, n):
        self.matched_count = n


class _Collection:
    def __init__(self, docs, key):
        self.docs, self.key = docs, key

    def _hit(self, query):
        return [d for d in self.docs if d[self.key] == query[self.key]]

    def update_one(self, query, update):
        hits = self._hit(query)[:1]
        for d in hits:
            d.update(update["$set"])
        return _Result(len(hits))

    def update_many(self, query, update):
        hits = self._hit(query)
        for d in hits:
            d.update(update["$set"])
        return _Result(len(hits))


def test_push_sets_label_on_domain_and_all_its_alerts():
    db = {
        "domains": _Collection([{"_id": "a.com"}, {"_id": "x.com"}], "_id"),
        "alerts": _Collection(
            [{"domain": "a.com"}, {"domain": "a.com"}, {"domain": "x.com"}], "domain"
        ),
    }
    assert push(db, {"a.com": {"manual_label": "phishing", "label_rank": 2}}) == (1, 2)
    assert db["alerts"].docs[0]["label_rank"] == 2 and "label_rank" not in db["alerts"].docs[2]
