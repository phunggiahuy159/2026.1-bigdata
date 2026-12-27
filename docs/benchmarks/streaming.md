# Streaming benchmarks (P3, `stream_detect`)

Sections are in the order the runs were made, so later sections correct earlier ones. The capacity of the live
job on the three VMs, after scoring once and the pre-filter, is in the last section,
[Live job on the three VMs](#live-job-on-the-three-vms-20-and-27-december-2026); it supersedes the
"one core, 10-30 certificates/s" conclusions above it.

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
  job is roughly 10-30 certificates/s, while `ct.raw` carries about 320/s live (report, Table 1).
  The live job therefore needs more executors, and scoring once instead of twice, before the latency figure
  would hold at the real rate. Done later: see the last section (three executors keep up, alert p50 109 s).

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

## Throughput of the whole job on one core (`SCORE_CACHE`, batch size; local, 1 core)

Cluster run 2 on three nodes (`docs/deploy/multinode.md`): with `PREFILTER=1` each query handled 234-342 rows/s
(10-30 before) on a 1-core executor, still below the live rate of about 320 certificates/s. All three queries
(`alerts`, `counts`, `totals`) read `ct.raw` and repeat parse, dedupe, explode and score. Measured here with
`jobs/stream_detect/bench/throughput.py`: `local[1]`, the first 40,000 certificates of the real sample, one file
per micro-batch, `PREFILTER` on, the job's own transforms and state operator, sink replaced by a row count
(**Kafka, MongoDB, Redis and the S3 checkpoint are not included**, so absolute numbers are higher than on the
cluster). "Certificates/s" is certificates read by the job divided by wall time with all queries running at once.

| Queries | Micro-batch | `SCORE_CACHE` off | `SCORE_CACHE` on | Time per micro-batch, per query (off -> on) |
| --- | ---: | ---: | ---: | --- |
| alerts only | 2,000 | 747 | not run | 2.3 s |
| alerts + counts | 2,000 | 619 / 621 | 617 / 640 | 3.0 s -> 2.8-3.0 s |
| alerts + counts + totals | 2,000 | 432 | 551 | 4.3 s -> 3.2 s |
| alerts + counts | 10,000 | 1,098 | 1,639 | 7.6-7.8 s -> 4.6-4.7 s |
| alerts + counts + totals | 10,000 | 803 | 1,354 | 10.6-11.1 s -> 5.4-5.6 s |

What this shows:

- A second and third query cost about as much as the first: 747 certificates/s for `alerts` alone falls to 432
  with three queries. Only part of that is scoring; most is per-batch work that every query repeats.
- A larger micro-batch helps most: at 2,000 certificates per batch, a batch takes 2.3 s even for one query, so a
  fixed cost per batch dominates. With 10,000 per batch the same two queries go from 619 to 1,098 certificates/s,
  and three queries from 432 to 803.
- `SCORE_CACHE=1` (now the default; a per-worker cache of `fqdn` to score, 50,000 entries, `transform.py`) gives
  nothing at 2,000 per batch with two queries (619 to 617-640, within run-to-run noise), but at 10,000 per batch it
  lifts two queries to 1,639 (+49%) and three to 1,354 (+69%), because the second and third query find the names
  already scored. Results are identical; only the work is shared.
- Together (10,000 per batch, cache on) the three-query job runs at 1,354 against 432 certificates/s, 3.1x.

**Scoring once (done, D9; not re-measured).** On the 3-VM cluster on 19 Dec 2026 `ct.raw` arrived at 602
certificates/s (earlier about 320/s). Every query read `ct.raw` and repeated parse, name split and scoring; the
2-core executor was saturated, micro-batches took 5-10 minutes and the alert latency was p50 about 567 s and
p95 about 785 s (about 9.5 minutes) even with `PREFILTER`, `SCORE_CACHE` and a 30 s trigger. Now a `score`
query reads `ct.raw` once (parse, dedupe, explode, prefilter, score, `MIN_SCORE` filter) and writes JSON rows
(`SCORED_SCHEMA` in `transform.py`, key = registered domain) to Kafka `SCORED_TOPIC` (default `ct.scored`,
checkpoint `{base}/score`); `alerts`, `counts` and `totals` read `ct.scored` with an explicit schema and the
event-time watermark is rebuilt from `seen_ts`. Output modes are unchanged (append, update, complete).
The cost is one more Kafka hop. The figures in the sections above are from before this change; it was
measured afterwards on the three VMs (last section).

The Kafka sink is at-least-once: after a restart a scored row can be written twice. `alerts` is unaffected
(state per domain emits only for a new domain or a higher score). `counts` drops duplicates of
(`sha256`, `brand_id`) within the watermark, so a duplicate is counted twice only if it arrives after that
state was cleaned; we accept that small overcount. The Redis counts are `SET`, so a re-run batch rewrites the
same values.

**Proposal for `PROFILE=demo`** (the manifest is P1's, not changed here): `TRIGGER_SECONDS=30` and, if the
executor can have it, 2 cores. One core at about 1,350 certificates/s locally is 4x the live rate, but the
cluster figure (234-342 rows/s per query) was well below the local one for the same code, which we did not explain (S3 checkpoint, Kafka,
Mongo and Redis sinks are all absent here), so one core is not proven and two is the safer figure. Not run on
the cluster.

## Latency of the running job, read-only (`make detect-latency`)

Command: `make detect-latency [DETECT_MINUTES=15] [DETECT_END=now|latest]` (any cluster, uses `KUBECONFIG`). It
reads `alerts.v1` through `kubectl exec` into the broker (consumer without offset commit, nothing is written),
and prints p50, p95 and max of `Kafka write time - alert_ts`, where `alert_ts` is the `seen_ts` the collector
gave the certificate. So it covers collector, Kafka, Spark and the write to `alerts.v1`; it does not include
the MongoDB write that follows (median 0.72 s per batch, see above) and it assumes node clocks agree. It prints
statistics only, no domain. Code: `jobs/stream_detect/bench/detect_latency.py`.

First run, on the `bigd` cluster, on **old data**: `alerts.v1` held 8,424 alerts written on 12 Dec 2026 between
06:44 and 09:28 UTC, produced by the **old configuration** (one core, three queries each scoring, no
`PREFILTER`, no `SCORE_CACHE`, trigger 10 s). It is not the configuration of `PROFILE=demo`.

| Alerts written in (UTC, 12 Dec) | Alerts | p50 (s) | p95 (s) |
| --- | ---: | ---: | ---: |
| 06:00-07:00 | 626 | 243 | 419 |
| 07:00-08:00 | 3,506 | 787 | 1,776 |
| 08:00-09:00 | 1,868 | 2,221 | 3,002 |
| 09:00-09:28 | 2,424 | 3,715 | 4,749 |

Last 15 minutes of that data (`DETECT_END=latest`): 2,424 alerts, p50 3,714.7 s, p95 4,749.3 s, max 4,878.4 s;
last 120 minutes: 6,275 alerts, p50 2,347.2 s, p95 4,559.8 s. Latency grew every hour: the job was falling
behind the input and the delay was a growing backlog, which agrees with the throughput gap in the sections
above (one core, about 10-30 certificates/s per query against about 320/s). We did not check why the backlog
started or what the job was doing before 06:44. These numbers say nothing about the current configuration
(`PREFILTER`, `SCORE_CACHE`, `TRIGGER_SECONDS=30`, 2 cores), which still has to be measured with this command.

**Two executors** (`PROFILE=demo STREAM_EXECUTORS=2`): one core each, 1g heap + 1280m overhead (decision and the
OOMKilled history behind it in `docs/deploy/multinode.md`). `ct.raw` has 6 partitions, so two 1-core executors
run two tasks at a time with three partitions each. Measured later on the three VMs (last section):
two executors processed about 700 records/s and fell behind the feed; three kept up.

**All three output modes run in the deployment.** `deploy/spark/stream-detect.yaml` sets `ENABLE_TOTALS=1`
(an independent review pointed out that without it only append and update ran). The `totals` query (complete,
brand x hour) reads `ct.scored`, so it adds little work. Its state cannot be cleaned by the watermark; groups are
bounded by brands x hours (at most about 2,700 per day, size not measured). `totals_stream` accepts only events
between 24 h old and 1 h ahead (`TOTALS_KEEP_HOURS`), which stops a wrong `seen_ts` from creating groups without
limit but does not remove old groups; clear the `totals` checkpoint to reset. Not measured on the cluster.

## Live job on the three VMs (20 and 27 December 2026)

Code after #84 and #85 (one `score` query writes `ct.scored`; `alerts`, `counts`, `totals` read it), settings of
`PROFILE=lite`: `TRIGGER_SECONDS` 30, `PREFILTER` on, `ENABLE_TOTALS` 1. Score throughput is
`processedRowsPerSecond` of the `score` query in the driver log; alert latency is `make detect-latency`.

**20 December, one site** (storage and batch VMs only; MongoDB and Redis temporary, on the batch VM). One executor:

| Run | Score query | Input on `ct.raw` | Alerts; latency p50 / p95 / max |
| --- | --- | --- | --- |
| 1: 2 cores, about 20 min | 461-602 records/s | 760-1,300/s | 3; 747.7 / 748.0 / 748.0 s |
| 2: 3 cores, about 2 h 54 min | 640-878 records/s; batches grew to 1,544,023 rows in 2,267 s | 904-1,097/s | 1,536 in the last 15 min; 4,055.6 / 5,326.2 / 5,471.6 s |

One executor did not keep up; latency grew without bound.

**27 December, three VMs on one LAN** (ping 4-14 ms, 13-16 MB/s between VMs), as deployed for the demo:
driver (1 core, 512 MiB + 384 MiB) on vm3, executors of 1 core each (768 MiB + 1,280 MiB). The third executor
stayed `Pending` until vm3 got the label `bigd.role/stream-exec` at 16:56 UTC.

| Executors | Score query | Input on `ct.raw` | Alerts; latency p50 / p95 / max |
| --- | --- | --- | --- |
| 2 (vm2), 16:16-16:56 UTC | 693-703 records/s; batches of 297,805-363,010 rows took 430-516 s and grew | about 910/s | 65 in 15 min to 16:53, including the backlog after the start; 1,692.4 / 2,313.4 / 2,581.0 s |
| 3 (2 on vm2, 1 on vm3), from 16:56 UTC | 1,613-1,653 records/s while catching up (173,662-392,902 rows per batch); batch time fell 491 -> 238 -> 108 -> 65 -> 46 -> 33 s; then 26 batches of 11,265-30,916 rows in 17-45 s (17:07-17:20) | 587-913/s | 244 in 10 min to 17:19; 109.4 / 151.4 / 189.2 s |

Three executors keep up with the feed; two do not. The gain is larger than one more core alone would give.
Likely reasons, not tested separately: `ct.raw` has six partitions, so two cores run each batch in three waves
of tasks and three cores in two, and the third executor ran on the VM with the most idle CPU. Alerts still take
about two minutes: a certificate waits for a score batch (17-45 s) and then for the queries that read `ct.scored`,
whose batches took up to about 85 s. Raw data
of the run: driver log, offsets every 2 minutes, parser `prog.py` (kept outside the repo).
