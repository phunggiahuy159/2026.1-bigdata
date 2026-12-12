# Lessons Learned 05 – System Integration

Numbers come from `docs/benchmarks/ml.md` and the job logs on the `bigd` cluster (December 2026).

### Lesson 1: The shared Spark image runs Python 3.10, the repo runs 3.11
**Problem Description** – The first scoring code used `datetime.UTC` (Python 3.11). The tests passed locally, but the Spark image is based on `apache/spark:3.5.9-...-python3` with Python 3.10 (`docker/spark/Dockerfile`), where that name does not exist. The job would have failed on the cluster only.
**Approaches Tried** – Rebuilding the shared `bigd/spark` tag with our code: rejected, other jobs (`stream-bronze`, `stream-detect`) run from it and the team lead asked not to overwrite it. Raising the image's Python version: not ours to change.
**Final Solution** – Use `timezone.utc` in code that runs inside the image (`jobs/batch_ml/job.py`, same as `jobs/stream_detect/sink.py`) and build a separate tag `bigd/spark:3.5.9-p5ml` from the same Dockerfile for our jobs. All batch_ml steps then ran on the cluster: label (177,541 rule labels), train, score (282,254 domains).
**Key Takeaways** – Local tests on a newer Python do not prove the image works. Keep the code that executes on the cluster to the image's Python version, and give experimental jobs their own image tag.

### Lesson 2: Two writers, one MongoDB document
**Problem Description** – P3's speed layer and our batch scorer both write `domains`. A scoring run that replaced whole documents, or an old run finishing late, would erase the other layer's fields or newer scores.
**Approaches Tried** – `replaceOne` (loses `speed`); `$set` of single fields (leaves stale `campaign_id`); a filter with `batch.scored_ts < new` plus upsert (fails with duplicate `_id` when the document exists but does not match).
**Final Solution** – The contract (`contracts/mongodb/README.md`) fixes the rule: each layer `$set`s its whole block, and the "newer wins" test sits inside an aggregation-pipeline update with filter `{_id}` only. `jobs/batch_ml/score.py` writes that update from the executors with pymongo (`foreachPartition`), nothing is collected to the driver. The dashboard computes the effective score at read time (batch if present, else speed) and has a page that shows both side by side.
**Key Takeaways** – Put the merge rule in the contract before two people write code against it. Computing the effective score when reading avoids a third writer. One run created 282,254 batch-only documents in `domains`, much more than the 1,000-odd alerts the speed layer produced; the next step should write only domains above a score floor.

### Lesson 3: A 1 GB driver is killed by the container, not by the JVM
**Problem Description** – `batch-ml-train` fits three CrossValidator models in one driver. Twice the driver pod ended `OOMKilled` (exit 137) after the second model, with no Python or Spark exception in the log.
**Approaches Tried** – Keeping only the best model in memory and persisting the training frame with `MEMORY_AND_DISK`: the run still died at the third model. Raising the heap: against the 1 g limit asked for the shared machine.
**Final Solution** – Heap stays 1 g; `memoryOverhead` of the driver went from 384m to 768m (`jobs/batch_ml/k8s/batch-ml.yaml`), where py4j objects and the Python process live. The third attempt completed in about 4 minutes.
**Key Takeaways** – Exit 137 with no stack trace points at the container limit: look at overhead before heap. Model fitting from PySpark keeps off-heap state that a plain batch job does not.

### Lesson 4: Build context rules can silently exclude your module
**Problem Description** – `docker build` for the dashboard failed with `"/serving/app": not found` although the files existed: the root `.dockerignore` (owned by P1) excludes `serving/`.
**Approaches Tried** – Editing the root `.dockerignore`: not our file. Copying files into the Dockerfile from another path: fragile.
**Final Solution** – BuildKit prefers `<Dockerfile>.dockerignore`, so `serving/Dockerfile.dockerignore` lists exactly what that image needs. The image (843 MB, mostly pandas/pyarrow pulled by Streamlit) runs as user 10002 with requests 128 MiB and limits 384 MiB.
**Key Takeaways** – Per-Dockerfile ignore files keep modules independent of the root ignore list. Image size and runtime memory are different numbers: the 843 MB image runs inside a 384 MiB limit.
