# Streaming benchmarks (P3, `stream_detect`)

Only the experiment below has been run so far. The watermark 1/5/15 min table, the kill-the-driver
recovery log and the p50/p95 latency measurement are **not done yet**.

## Late data vs watermark (local, no Kafka)

Test: `tests/stream_detect/test_streaming.py::test_late_records_beyond_watermark_are_dropped`.
A file source stands in for Kafka (`ct.raw` and the cluster were not touched). The same checkpoint is
reused across two `availableNow` runs. Watermark delay is 5 minutes, `dropDuplicatesWithinWatermark(sha256)`
runs before the per-domain state.

| Run | Record event time | Watermark at arrival | Result |
| --- | --- | --- | --- |
| 1 | T+30 min | none yet | alert (moves watermark to T+25 min) |
| 2 | T+10 min (20 min late) | T+25 min | **dropped**, no alert |
| 2 | T+28 min (2 min late, inside the 5 min delay) | T+25 min | alert |

A record older than the watermark is dropped silently by the dedup state; nothing is written to `ct.dlq`.
The watermark delay therefore decides how much lateness we accept and how long dedup state lives.

## Watermark 1 / 5 / 15 minutes (local, 1.3M certificates)

Code: `jobs/stream_detect/bench/watermark.py` (local[2], Spark 3.5.9, no cluster). Input: the first
1,300,000 records of `ct.raw` as retained on the cluster (a 23.7 minute span of event time), reduced to
`sha256, seen_ts, all_domains`. Arrival order is **synthetic for lateness**: 5% of the records (seed 7) are
delayed by a uniform 0-20 minutes, the rest arrive in `seen_ts` order. One input file of 2,000 records is one
micro-batch (651 batches). Query: `withWatermark` + `dropDuplicatesWithinWatermark(sha256)`, then a 1-minute
window count in `append` mode. Figures come from `StreamingQueryProgress` (`numRowsDroppedByWatermark`,
`numRowsTotal`, `memoryUsedBytes`, summed over the dedup and window operators; maximum over the run).

| Watermark | Late rows dropped | % of input | Windows emitted | Emit lag p50 / p95 (event time) | State rows (max) | State memory (max) |
| --- | --- | --- | --- | --- | --- | --- |
| 1 min | 57,958 | 4.46% | 23 | 58 s / 61 s | 214,337 | 70.5 MB |
| 5 min | 28,148 | 2.17% | 19 | 297 s / 304 s | 739,055 | 230.4 MB |
| 15 min | 2,926 | 0.23% | 9 | 899 s / 901 s | 1,117,870 | 304.5 MB |

Emit lag is `max event time seen when the window was emitted - window end`; it was sampled from
progress reports, so it is accurate to about one batch. It is the watermark delay, as expected.
About 65,000 records (5%) were delayed on purpose, so the 1-minute watermark loses almost all of them and
15 minutes loses the ones that arrive in the tail after the data ended. A longer watermark keeps more late
data but delays a closed window by the same amount and holds more state (about 4.3x the memory from
1 to 15 minutes). The lateness here is injected, not observed: in the raw replay order the real lateness
was at most about 2 minutes (30,000-record sample).

## End-to-end latency, `ct.lat` to `alerts.lat` (cluster)

Code: `jobs/stream_detect/bench/latency.py`, manifest `jobs/stream_detect/bench/stream-detect-lat.yaml`
(image `@SPARK_IMAGE@`, default `bigd/spark:3.5.9-2`). The production `stream-detect` was paused during the test and restored after. To run it, substitute the placeholders the same way as the Makefile: `sed -e 's#@SPARK_IMAGE@#bigd/spark:3.5.9-2#' -e 's#@PULL_POLICY@#Never#' jobs/stream_detect/bench/stream-detect-lat.yaml | kubectl apply -f -`
(multi-node k3s: image `$REGISTRY/bigd/spark:3.5.9-2` and `IfNotPresent`, see `docs/deploy/multinode.md`).
Test topics `ct.lat` and `alerts.lat`, MongoDB collections `lat_alerts`, `lat_domains`, Redis db 1: none of
the real topics, collections or keys was written. Input: real `ct.raw` records replayed at a fixed rate with
`MIN_SCORE=0` (every new registered domain becomes an alert, to get thousands of samples). Latency =
Kafka timestamp of the alert in `alerts.lat` minus Kafka timestamp of the certificate in `ct.lat`, joined by
`sha256`. Executor: 1 core, 1 GB heap + 1 GB overhead; two queries (alerts, counts) each score every name.

| Run | Rate | Trigger | Certificates | Alerts matched | p50 | p95 | p99 | max |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A | 100/s | 10 s | 12,000 | 9,131 | 66.8 s | 94.6 s | 99.7 s | 101.5 s |
| B | 30/s | 10 s | 3,868 | 3,216 | 17.0 s | 26.7 s | 29.4 s | 30.4 s |
| C | 10/s | 10 s | 2,499 | 2,051 | 12.0 s | 16.9 s | 17.8 s | 18.4 s |
| D | 10/s | 2 s | 1,990 | 1,579 | 24.6 s | 86.1 s | 94.2 s | 95.7 s |

- A is overloaded: batches take longer than the trigger and a backlog builds, so latency is queueing.
- C is the best case measured: about 12 s p50, close to the 10 s trigger plus a batch of about 7 s.
- D (2 s trigger) was **worse** and we did not find out why; we did not repeat it. Batches already take several
  seconds, so a shorter trigger only makes them run back to back. Treat D as unexplained, not as a result.
- Sink cost after the Kafka write (Mongo + Redis, per batch, 40 batches of run C): median 0.72 s, max 3.05 s,
  so an alert is visible in MongoDB roughly 1 s after it is in Kafka. We did not timestamp MongoDB writes
  per document (the `alerts` and `domains` contracts have no field for it), so this is a per-batch figure.
- The goal "within a few seconds" is **not met**: 12 s at light load. Sustained capacity of one core with this
  job is roughly 10-30 certificates/s, while `ct.raw` carries about 320/s live (`docs/report/data-source.md`).
  The live job therefore needs more executors, and scoring once instead of twice, before the latency figure
  would hold at the real rate. Not done.

## Cheap pre-filter before the scoring UDF (`PREFILTER`, local)

Why: one core scores only 10-30 certificates/s in the cluster job, while `ct.raw` carries about 320/s live.
`PREFILTER=1` (default off) puts a JVM-side `rlike` before the Python UDF so that only names that can match a
brand reach Python. Code: `jobs/stream_detect/prefilter.py`; measurement: `jobs/stream_detect/bench/prefilter.py`
(local mode, no cluster, no domain opened). The regex is generated from `brands.yaml` with the same rules as
`scamradar_core.matching`: keywords of 4 characters or fewer and aliases must appear whole; keywords of 5-11
characters must appear with at most one edit (substitution, deletion, insertion); keywords of 12 or more
characters need one of three pieces intact (pigeonhole, as `match_brand` does for 2 edits). Each character is
widened by the confusable table (digits for letters, `rn`~m, `vv`~w, `cl`~d), separators are removed first, and
names with `xn--` or non-ASCII characters always pass. The patterns are merged into a prefix tree, because a
flat alternation (one branch per variant) was only 1.3x faster (101 s against 132 s) while the tree is 5x.

**Recall**, against the same names scored without the filter (alert = score >= 40):

| Set | Names | Kept by filter | Brand-matched names lost | Alerts lost |
| --- | ---: | ---: | ---: | ---: |
| Regression CSVs (`tests/scamradar_core`, hand-written) | 199 | 108 (54.3%) | 0 of 51 | 1 of 44 |
| 300,000 real `ct.raw` certificates (275,758 distinct names) | 275,758 | 43,747 (15.9%) | 0 of 862 | 2 of 629 |

Every name that matches a brand (exact, homoglyph or typo) is kept, so no typo or homoglyph case is lost. What
is lost are alerts that do **not** match any brand and reach 40 only by stacking generic signals (keywords,
risky TLD, hyphens, long label): `hxxps://update-account-secure-login[.]icu` (50) in the regression set, and
two long `.ph` names (45, 42) in the real sample. Both of those contain the word instagram or facebook, but
these brands are `optional` in `brands.yaml` and not loaded. With the filter on, the job reports only
brand-related alerts; this is a trade-off, and the default stays off.

**Throughput**, first 100,000 certificates of the same sample (144,024 names), `local[2]`, one machine, scoring
only (Kafka, state and sinks not included), two runs each:

| PREFILTER | Alerts | Time (s) | Names/s |
| --- | ---: | ---: | ---: |
| off | 363 | 132.2 / 129.6 | 1,089 / 1,111 |
| on | 361 | 25.2 / 25.0 | 5,712 / 5,754 |

About 5.2x on this sample. The gain depends on the share of names that pass (15.9% here); a sample with more
brand-like names gains less. These are scoring-stage figures in local mode; we did not measure the end-to-end
latency of the cluster job with the filter on.
