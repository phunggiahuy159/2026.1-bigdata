# Lessons Learned 03 – Stream Processing

Everything below happened while building and running `jobs/stream_detect`. Latency (p50/p95), the watermark 1/5/15 min table and the kill-the-driver test are **not measured yet** (`docs/benchmarks/streaming.md`).

### Lesson 1: One output mode per sink, chosen by what the sink can accept
**Problem Description** – `stream_detect` has three outputs with different shapes: a stream of alerts, a count per brand per minute, and a small total per brand. Spark refuses invalid mode/operator combinations only when the query starts, so the choice has to be made on purpose.
**Approaches Tried** – (1) `update` for everything: works for the counts, but the alert rows are final facts, and `update` would suggest they can be revised. (2) `append` for the counts: a window is emitted only after the watermark passes it, so the dashboard lags by the watermark delay plus the window. (3) `complete` for the counts: rewrites every group each batch and keeps all groups in state forever, because the watermark does not clean state in this mode.
**Final Solution** – alerts use `append` (`applyInPandasWithState` with `outputMode="Append"`; each emitted row is final), the per-minute counts use `update` (only changed (brand, minute) pairs are written to Redis with an absolute `SET`), and the per-hour brand table uses `complete` behind `ENABLE_TOTALS=1` because its group count is bounded (brands x hours). See `jobs/stream_detect/README.md`.
**Key Takeaways** – `append` means "this row will never change", `update` means "only changed rows", `complete` means "the whole table, forever in state". Pick by what the consumer needs and by whether the state can grow without bound.

### Lesson 2: 200 shuffle partitions meant 200 state stores, and the first executor was OOM-killed
**Problem Description** – The first run on the cluster lost its executor (`exit code 137, OOMKilled`) with `MetadataFetchFailedException: Missing an output location for shuffle`. The executor had 768 MB heap and 768 MB overhead.
**Approaches Tried** – Only one fix was tried per run: set `spark.sql.shuffle.partitions` to 6 (the partition count of `ct.raw`) and raise the executor to 1 GB heap + 1 GB overhead, then redeploy with a fresh checkpoint.
**Final Solution** – `deploy/spark/stream-detect.yaml` sets `spark.sql.shuffle.partitions: "6"` and the larger executor. After that the job ran and wrote alerts, MongoDB and Redis. We did not isolate which of the two changes mattered more. The partition count is part of the checkpoint, so changing it later means deleting the checkpoint.
**Key Takeaways** – In a stateful query the default 200 partitions are 200 state stores, which is a lot for a one-core executor. Set the partition count deliberately before the first checkpoint is written.

### Lesson 3: Late records are dropped silently once they are older than the watermark
**Problem Description** – We needed to know what happens to a certificate that arrives after the watermark has moved on, since `dropDuplicatesWithinWatermark` and the per-domain state both depend on it.
**Approaches Tried** – A local test with a file source and two `availableNow` runs on the same checkpoint (not Kafka, to avoid touching the cluster).
**Final Solution** – With a 5 minute delay and the watermark at T+25 min, a record at T+10 min produced no alert, while a record at T+28 min did (table in `docs/benchmarks/streaming.md`). Nothing is written to `ct.dlq` for the dropped record.
**Key Takeaways** – The watermark delay is the lateness budget. Dropped late data is invisible unless it is counted; a late-record counter is a worthwhile next step.
