# Lessons Learned 03 – Stream Processing

Everything below happened while building and running `jobs/stream_detect`. The kill-the-driver test is **not run yet**. Watermark and latency numbers: `docs/benchmarks/streaming.md`.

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

### Lesson 4: A longer watermark kept 10x more late data and cost 4x the state, and the pipeline missed its latency goal by a wide margin
**Problem Description** – We had to choose the watermark delay and show that results arrive within seconds. With 5% of 1.3M replayed certificates delayed on purpose by 0-20 minutes, the delay decides what is lost, when a window closes, and how much state is held.
**Approaches Tried** – Ran 1, 5 and 15 minutes on the same input (local, `StreamingQueryProgress`). Then measured end-to-end latency on the cluster at 100, 30 and 10 certificates/s with test topics, and once with a 2 s trigger.
**Final Solution** – Dropped late rows were 4.46%, 2.17% and 0.23% and state memory 70, 230 and 305 MB; a window closed exactly one watermark delay after its end (58, 297, 899 s). The default stays at 5 minutes as a middle point, not as a tuned value, because the lateness was injected. Latency at 10/s was p50 12 s, p95 17 s; at 100/s the job fell behind (p50 67 s). The 2 s trigger gave worse numbers that we could not explain.
**Key Takeaways** – The watermark trades lost late data against window delay and state size; measure all three, not one. Check the sustained throughput of the job (about 10-30 certs/s per core here against about 320/s live) before reporting a latency, because a saturated job measures queueing, not the pipeline. Scoring each name twice (two queries) is a cost worth removing.
