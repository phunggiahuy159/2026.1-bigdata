# Lessons Learned 09 – Data Quality & Testing

Numbers come from `tests/scamradar_core/` and `tests/stream_detect/`. The false-positive rate is on a hand-written benign set (131 domains aimed at known failure modes), not on live traffic.

### Lesson 1: Real alerts exposed false positives that the first 50 sample domains never showed
**Problem Description** – After `stream_detect` ran on live certificates, alerts appeared for names such as one containing `breweries` (matched to `napas`), one containing `payments` (matched to `winmart`), and `hazel-otter` (matched to `lotte_vn`). The library tests were green because the 50 sample domains were chosen to be caught, not to be left alone.
**Approaches Tried** – (1) Raise `MIN_SCORE`: hides the symptom and also loses real phishing at score 45. (2) Fix the matching rules.
**Final Solution** – Added `benign_domains.csv` (131 hand-written domains) and measured: 23 of 131 flagged (17.6%) before, 0 of 131 after. Rule changes: no substring match across token boundaries; fuzzy windows over a joined label only when the rest of the label is a scam keyword; distance 2 only for names of 12+ characters; generic keywords (`customs`, `ebanking`) removed. A second file, `brand_mentions.csv`, keeps names that contain a brand verbatim flagged on purpose, and 7 typosquat cases must still be caught.
**Key Takeaways** – Test precision with a set of things that must stay quiet, next to the set that must be caught. The benign set was written to target known failures, so 0% is a regression guard, not an estimate of live accuracy.

### Lesson 2: Results depended on set ordering, which only a different hash seed revealed
**Problem Description** – A brand-mention test passed or failed depending on the run: the same keyword existed as both `sub5` and `tok` entries and the winner depended on iteration order of a `set`.
**Approaches Tried** – Reran `pytest` with `PYTHONHASHSEED=1, 2, 3` to confirm the dependence.
**Final Solution** – Ties are broken by a fixed mode order (`sub5 > sub4 > tok`) and the index is sorted by `(length, brand, mode)`. Tests then passed under several seeds.
**Key Takeaways** – If a result can depend on dict/set ordering, run the suite with several `PYTHONHASHSEED` values once.

### Lesson 3: A test that checks only a subset of fields let a corrupted document through
**Problem Description** – A scripted edit of `sink.py` overwrote the `alert_ts` line of the MongoDB alert document with a duplicate `created_at` key. The tests stayed green because the contract test asserted `set(alert) <= allowed_fields`, which a missing field also satisfies.
**Approaches Tried** – Noticed by reading the diff, not by a test.
**Final Solution** – Fixed the line and added `alert["alert_ts"] == ROW["alert_ts"]` and the brand check to `test_alert_documents_follow_contract`.
**Key Takeaways** – "Only allowed keys" is not the same as "all required keys". Assert required fields and values, not just the absence of extra ones. Also: Spark Python workers are separate processes, so test fixtures must set `PYTHONPATH` for them, and the image runs Python 3.10 while tests run 3.11 (`datetime.UTC` failed only on the cluster).
