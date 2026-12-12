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
