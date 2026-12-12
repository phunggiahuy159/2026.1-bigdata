from datetime import date, datetime

from jobs.batch_ml.model import fit_cv, time_split
from jobs.batch_ml.score import batch_block, batch_update, score_frame, write_partition
from tests.batch_ml.test_model import make

NOW = datetime(2026, 12, 12, 8, 0)


class FakeColl:
    def __init__(self):
        self.calls = []

    def update_one(self, flt, update, upsert=False):
        self.calls.append((flt, update, upsert))


def test_score_frame_columns_and_range(spark):
    df = make(spark)
    train, test, _, _ = time_split(df)
    model = fit_cv(train, "lr", "full", folds=2)
    rows = score_frame(model, test.drop("y"), "v1", NOW).collect()
    assert len(rows) == 40
    assert all(0 <= r.score <= 100 for r in rows)
    assert all(r.reasons[0] == "ml_prob:v1" for r in rows)
    assert all(r.model_version == "v1" and r.score_date == date(2026, 12, 4) for r in rows)


def test_batch_block_matches_contract():
    row = {
        "score_date": date(2026, 12, 12),
        "score": 88,
        "reasons": ["ml_prob:v1"],
        "model_version": "v1",
        "scored_ms": 1_781_251_200_000,
    }
    b = batch_block(row)
    assert b["score_date"] == "2026-12-12" and isinstance(b["score"], int)
    assert b["scored_ts"] == 1_781_251_200_000
    assert b["campaign_id"] is None and b["anomaly_cluster"] is None


def test_batch_update_is_pipeline_not_replace():
    new = {"score_date": "2026-12-12", "scored_ts": 5}
    (stage,) = batch_update(new)
    cond = stage["$set"]["batch"]["$cond"]
    assert cond[1] == new and cond[2] == "$batch"


def test_write_partition_upserts_by_id():
    class R:
        def asDict(self):
            return {
                "registered_domain": "a.example",
                "score_date": date(2026, 12, 12),
                "score": 1,
                "reasons": [],
                "model_version": "v1",
                "scored_ms": 1,
            }

    coll = FakeColl()
    assert write_partition([R(), R()], coll) == 2
    assert all(c[0] == {"_id": "a.example"} and c[2] is True for c in coll.calls)
