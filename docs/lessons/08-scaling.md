# Lessons Learned 08 – Scaling

The planned experiments (Spark 1 to 3 executors, memory, `spark.sql.shuffle.partitions`, Kafka 3 to 6 partitions) have **not** been run yet; this entry records what we measured and decided about resources on a shared single-node cluster. Numbers: `deploy/services.yaml`, `deploy/README.md`, one measurement on 12 December 2026.

### Lesson 1: Plan RAM from `requests`, then check it against what the machine really uses
**Problem Description** – One server (12 threads, 30 GB RAM) runs the whole kind cluster and also another team's project, with five of us deploying Spark jobs. The platform alone adds up to 16.9 GiB of requests and each Spark job adds 2 to 7 GiB.
**Approaches Tried** – (1) Set no limits and let pods compete: a bad job could take the node. (2) Give every pod `requests` and `limits` (including init containers and Helm test pods, which we found were missing them) and keep the sum in one file, `deploy/services.yaml`, checked by `tests/deploy/test_services.py` against a 26 GiB budget (30 GiB minus 4 GiB for the OS and kind). (3) Compare with reality: with Kafka, MinIO, catalog, MongoDB, Redis, Spark Operator, `stream-bronze`, `stream-detect` and serving running, the kind node used 9.2 GiB and the host 15 GiB with 14 GiB available.
**Final Solution** – Requests are the planning ceiling and the test keeps the total inside the budget; the scenario table in `deploy/README.md` says what must be stopped for a 7 GiB batch run (Trino and one streaming job) or a 14 GiB scaling experiment (Trino, Airflow and the streaming jobs). Collection runs only 01:00-07:00 Vietnam time to save bandwidth and load.
**Key Takeaways** – A budget in a test fails the pull request that exceeds it, which a wiki page does not. Real use was well below requests, so the ceiling is conservative; it is the gaps (jobs without limits, a second project on the host) that cause outages.

### Lesson 2: Size Spark pods as heap plus overhead, and keep them in the same table as the platform
**Problem Description** – A Spark pod's memory is the JVM heap plus `memoryOverhead` (Python workers, off-heap). Counting only `spark.executor.memory` under-counts what Kubernetes reserves, so a node can be oversubscribed without any file saying so.
**Approaches Tried** – (1) Read sizes from each `SparkApplication`. (2) Add heap and overhead per role: `stream-bronze` driver 768m + 256m, executor 1536m + 512m; `stream-detect` driver 768m + 384m, executor 1g + 1g, one executor each.
**Final Solution** – The estimates in `deploy/README.md` (two streaming jobs about 6.6 GiB, one batch about 7 GiB) are derived from heap plus overhead and are meant to be replaced by the scaling experiment's measurements.
**Key Takeaways** – Count what Kubernetes reserves, not what Spark prints. Keep job sizes next to the platform sizes, because the next streaming job is what breaks the budget.

### Lesson 3: Disk is the other scarce resource, and image size counts
**Problem Description** – The same disk holds Kafka, MinIO, container images and the other project. It was at 92% (39 GB free) while we built the Spark image of 2.6 GB (Spark, Iceberg, Kafka, S3 and GraphFrames jars, `numpy`), and 86% (65 GB free) on the next measurement.
**Approaches Tried** – (1) Keep nominal volume sizes in `services.yaml` (252 GiB across the platform), far above the free space. (2) Pin retention and sizes from measurement instead: `ct.raw` retention was set from bytes per record (`docs/benchmarks/ingestion.md`). (3) Build one shared image (`bigd/spark`) instead of one per module, and load it into kind once.
**Final Solution** – One Spark image with hash-pinned jars, one `.dockerignore` that sends only `jobs/`, `libs/` and `docker/spark/` to the build, and a free-space check before large builds or collection windows.
**Key Takeaways** – Nominal volume sizes are promises, not reservations; the free space on the host is the real limit. A shared image trades a few hundred MB per job for one build and one place to pin versions.

### Lesson 4: Parallel pull requests collide on the one file everybody edits
**Problem Description** – The root `Makefile` is shared. Two pull requests (the Spark image and the collector) both added a variable and a `.PHONY` entry in the same lines, so GitHub marked one `CONFLICTING` and CI did not run at all.
**Approaches Tried** – (1) Merge `main` into the branch and resolve the one conflicting block (variables and `.PHONY`) by hand, keeping both sets of targets. (2) Keep per-module targets in the module's own `Makefile` (`serving/Makefile`) so they do not touch the root file.
**Final Solution** – The conflict was resolved by merging `main` (no force push) and the tests were re-run (516 passed) before pushing. New module targets go in the module's own `Makefile`, included from the root only when the team agrees.
**Key Takeaways** – A pull request with a conflict shows no CI result, which looks like "CI is slow". Check the mergeable state first, and pull `main` before editing a shared file.

### Lesson 5: Measure each optional pod, and keep the heavy ones switchable
**Problem Description** – The plan counted Prometheus, Grafana and Airflow with chart estimates (kube-prometheus-stack 2 GiB, Airflow 4 GiB) while the host had 11-14 GiB available and another project running.
**Approaches Tried** – (1) Charts with operators and several components: too heavy for the budget. (2) Plain manifests: one Prometheus server (2-day retention, 512 MiB limit), one Grafana (limit raised from 256 to 384 MiB after it measured 255 MiB), one Airflow pod (`airflow standalone`, SQLite, LocalExecutor, 1.5 GiB limit, `replicas: 0` by default). (3) Measure after start (cgroup `memory.current`).
**Final Solution** – Measured on 13 December 2026: Airflow 0.84 GiB right after start and 1.1 GiB after running a DAG that created a SparkApplication; Prometheus 58 MiB; Grafana 255 MiB (187 MiB anon, the rest reclaimable page cache, no OOM, but too close to the old 256 MiB limit); kafka-exporter 29 MiB. `services.yaml` now counts them from the manifests (monitoring 384 MiB requests; Airflow 1 GiB only while on) and `make airflow-down` returns the RAM.
**Key Takeaways** – Switching a heavy component on and off by `make` is cheaper than sizing the machine for it all the time. Page cache counts in cgroup memory, so judge a limit by the anonymous part and by `oom_kill` events, not by the raw number.

