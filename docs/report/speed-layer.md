# Speed layer (P3)

Code: `jobs/stream_detect/`, `libs/scamradar_core/`. Measurements: `docs/benchmarks/streaming.md`.

## What it does
Reads `ct.raw`, removes duplicates by `sha256` inside a watermark, scores each name with `scamradar_core`
(0-100 plus reasons), keeps per-domain state, and emits an alert only when a registered domain is new or its
score rises. Alerts go to Kafka `alerts.v1`, MongoDB (`alerts`, `domains.speed`) and Redis
(`top:suspicious:1h`); per-brand per-minute counts go to Redis `cnt:{brand}:{minute}`.
Output modes: `append` (alerts, final rows), `update` (per-minute counts), `complete` (small per-hour brand table).

## Results
| Question | Measured |
| --- | --- |
| Late data vs watermark (1.3M certificates, 5% delayed 0-20 min on purpose) | dropped 4.46% / 2.17% / 0.23% at 1 / 5 / 15 min; state 70 / 230 / 305 MB |
| End-to-end latency, cert in `ct.lat` to alert in `alerts.lat` | p50 12 s, p95 17 s at 10 certs/s; p50 17 s, p95 27 s at 30/s; overloaded at 100/s (p50 67 s) |
| False alerts on a hand-written benign set (131 domains, threshold 40) | 17.6% before, 0% after the matching fix (a regression guard, not a live estimate) |

## Limits
- Latency target of a few seconds is not met (12 s at light load); one core sustains about 10-30 certs/s, live is about 320/s.
- The kill-the-driver recovery test has not been run.
- Lateness in the watermark table is injected, not observed.
