from bson import Int64

from jobs.batch_ml.campaigns import campaign_document, sync_campaigns


class Result:
    def __init__(self, n):
        self.deleted_count = n


class FakeColl:
    def __init__(self, docs):
        self.docs = {d["_id"]: d for d in docs}

    def find_one(self, query, sort=None, projection=None):
        top = max(self.docs.values(), key=lambda d: d["run_date"], default=None)
        return top

    def replace_one(self, flt, doc, upsert=False):
        assert upsert and flt == {"_id": doc["_id"]}
        self.docs[doc["_id"]] = doc

    def delete_many(self, flt):
        lim = flt["run_date"]["$lt"]
        old = [k for k, d in self.docs.items() if d["run_date"] < lim]
        for k in old:
            del self.docs[k]
        return Result(len(old))


def row(cid="c1", run="2026-12-12", **kw):
    base = {
        "campaign_id": cid, "run_date": run, "domain_count": 2,
        "domains": ["a.example", "b.example"],
        "brands": ["acb"], "shared_ips": None, "shared_nameservers": ["ns.example"],
        "asns": [64500, 4200000000], "hub_node": "ns.example", "hub_rank": 0.5,
        "first_seen_ts_ms": 1781200000000, "last_seen_ts_ms": None,
    }  # fmt: skip
    return {**base, **kw}


def test_document_matches_contract_types():
    d = campaign_document(row())
    assert d["_id"] == "c1" and d["shared_ips"] == []
    assert all(type(a) is Int64 for a in d["asns"]) and d["asns"][1] == 4_200_000_000
    assert d["first_seen_ts"] == 1781200000000 and d["last_seen_ts"] is None
    assert isinstance(d["hub_rank"], float)


def test_sync_replaces_latest_and_deletes_older():
    coll = FakeColl(
        [{"_id": "old", "run_date": "2026-12-11"}, {"_id": "c1", "run_date": "2026-12-11"}]
    )
    out = sync_campaigns(
        coll, [campaign_document(row("c1")), campaign_document(row("c2"))], "2026-12-12"
    )
    assert out == {"written": 2, "deleted": 1, "skipped": 0}
    assert set(coll.docs) == {"c1", "c2"} and coll.docs["c1"]["run_date"] == "2026-12-12"


def test_sync_skips_older_run_date():
    coll = FakeColl([{"_id": "new", "run_date": "2026-12-13"}])
    out = sync_campaigns(coll, [campaign_document(row("c1", "2026-12-12"))], "2026-12-12")
    assert out["skipped"] == 1 and set(coll.docs) == {"new"}
