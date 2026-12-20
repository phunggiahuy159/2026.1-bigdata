# Demo script (8–10 minutes, three-VM k3s cluster)

The demo runs on the three-VM k3s cluster (two laptops joined by Tailscale), not on kind. All commands use the cluster's own kubeconfig:

```bash
export KUBECONFIG=$HOME/bigd/kube/config-vm        # file written by `make vm-kubeconfig`; never the kubeconfig of another cluster
```

Never open a domain shown on screen. Domains on the dashboard are defanged (`hxxps://abc[.]com`) and there is no link to click.

## Preparation (before the audience arrives)

Full checklist: `docs/deploy/multinode.md`, section "Hôm demo: dựng và kiểm trong 15 phút". In short:

1. All three VMs on, on the **same LAN** (collector, Kafka, driver and executors must share a site; see "If it breaks" below). `make vm-status VM_PROFILE=lite`: three nodes `Ready`, no `Pending` pod.
2. `make collect-on` done at least 10 minutes earlier; `stream-detect` `RUNNING`; `serving` ready.
3. The batch score exists. A clean cluster has no model in `s3a://models/domain_clf/v1`: copy it with `make -f jobs/batch_ml/Makefile model-export` (on the old cluster, read-only), `make -f jobs/batch_ml/Makefile model-import` (`vm-deploy` already does this), then `make -f jobs/batch_ml/Makefile demo-score DAY=<a day with features>`; or `demo-train` to train on the spot. Details: `docs/deploy/multinode.md`, section "Mô hình cho cụm sạch".
4. Dashboard open: `kubectl port-forward -n serving svc/serving 8501:8501`, then the browser on `localhost:8501` (or the NodePort the operator set in `vm-deploy`).
5. Terminal 1: watch commands below. Terminal 2: the fault commands. Know which VM carries which broker: `kubectl get pods -n kafka -o wide -l strimzi.io/pool-name=broker`.
6. Do **not** rely on live batch: on the VMs silver took 905 s, features 1,816 s, gold 345 s and graph 548 s, so the demo shows the stored results.

## Script

| Min | Show (command) | Say | If it breaks |
| --- | --- | --- | --- |
| 0:00 | Dashboard, page **Feed cảnh báo**, score slider at 50, brand filter | Real alerts from the speed layer, read from MongoDB `alerts`; domains are defanged by design. | No alerts: `kubectl get sparkapplication stream-detect -n spark` must be `RUNNING`; check `make collect-on`. Still empty: switch to sample data (`SCAMRADAR_DATA=sample`) and say so. |
| 1:30 | Page **Chi tiết cảnh báo**, then **Gộp điểm speed và batch** | One alert with score and reasons; the same domain scored twice, speed rule at issuance and batch model later. | No batch column: the model was not imported or `demo-score` did not run; show the page on sample data and say the score step needs the model. |
| 2:30 | `make vm-status VM_PROFILE=lite` (or `kubectl get nodes -L bigd.role/storage,bigd.role/streaming,bigd.role/serving,bigd.role/batch,bigd.role/kafka`; `kubectl get pods -A -o wide`) | Three VMs, roles by label: storage (MinIO, catalog, certstream-server), batch (Spark executors, batch jobs), serving (MongoDB, Redis, Streamlit, collector, driver). One Kafka broker on each. | A node `NotReady`: the VM or Tailscale is down; do not start the fault test, show the table from `docs/deploy/multinode.md`. A pod `Pending`: RAM request does not fit, see the budget table in the same file. |
| 3:30 | `kubectl exec -n kafka bigd-kafka-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic ct.raw` | `ct.raw` has replication factor 3 and `min.insync.replicas` 2: each partition lists three replicas and an ISR of three. Racks are the three nodes. | `exec` fails: use another broker pod (`bigd-kafka-broker-1`). ISR already below 3: the cluster is recovering from an earlier fault; wait or skip to the next step with a warning. |
| 4:30 | Offsets twice, 30 s apart: `kubectl exec -n kafka bigd-kafka-broker-0 -- bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic ct.raw` | Baseline: the stream is growing (about 600 records/s measured on this cluster, 19 December). | Offsets flat: the collector is off or cannot reach the source; `make collect-on`, `kubectl get pods -n ingestion`. Do not continue the fault test until it grows. |
| 5:00 | **Fault**: delete the broker pod on the serving VM: `kubectl delete pod -n kafka <broker-on-serving-vm>` (name from the pod list). Then repeat the offsets command, `kubectl get sparkapplication stream-detect -n spark`, refresh the dashboard feed | A broker dies. The topic keeps accepting writes with two replicas; `ct.raw` still grows, `stream_detect` stays `RUNNING`, new alerts still appear. Measured last time: 24,773 records in 76 s with the broker gone, ISR full again after 137 s. | `ct.raw` stops: the group lost quorum (two VMs gone) or `min.insync.replicas` is not met; start the pod again and say the limit is one VM. The dashboard shows no new alert: alerts are rare (about 0.26/s); wait a minute and refresh. |
| 7:00 | Recovery: `kubectl get pods -n kafka -o wide -l strimzi.io/pool-name=broker`, then `kafka-topics.sh --describe --topic ct.raw --under-replicated-partitions` | The pod restarts on the same node, catches up, and the list of under-replicated partitions becomes empty (ISR back to three). | Still under-replicated after 3 minutes: say it takes about two minutes (137 s measured) and go on; return to this at the end. |
| 7:45 | `kubectl get pods -n spark -o wide` | Spark streaming is distributed: the driver sits on the serving VM, executors on the VMs with the `streaming` / `stream-exec` labels; each pod shows its node. | One executor only or a driver on another VM: say the lite profile configures two executors (one per VM) and that the second may still be starting; do not claim a speed-up, none was measured. |
| 8:30 | Dashboard page **Chiến dịch**; terminal `kubectl -n spark get sparkapplication`; the `ML_REPORT` line of the last `batch-ml-train` log | Batch results from the stored run: 72 campaigns in `gold.campaigns` (token links, no DNS enrichment yet); model trained on rule labels. Honest framing: label leak, see the benchmark limits; Safe Browsing gave only 11 positives. | Page empty: `campaigns` collection not synced; show `docs/benchmarks/ml.md` instead. |
| 9:15 | Close | What is really distributed: Kafka (tested) and Spark streaming; MinIO distributed and MongoDB replica set are configured and unit-tested but not yet run on this cluster; Redis, catalog and k3s server are single copies. | |
| 10:00 | Questions | Likely: why not open the sites (safety); why weak labels; why the cluster must be on one LAN (the 19 December incident: collector far from its source, `ct.raw` fell from 602 to 48 records/s; driver far from executors made each micro-batch take minutes). | |

**Latency after the `ct.scored` change (scoring once, several executors):** measured on the day of the demo; do not quote a number before it is measured. The only latency on record for this cluster is p50 567 s, p95 785 s (before the change).

## "If it breaks" in general

- **Whole cluster slow or a VM lost:** run the dashboard on sample data (`SCAMRADAR_DATA=sample`, no MongoDB needed) and show `docs/benchmarks/ml.md`, `docs/benchmarks/ingestion.md` and the measured tables in the report.
- **Powering off a VM instead of deleting a pod** is only safe for the batch VM and has not been rehearsed on this cluster: the driver of `stream_detect` is pinned to the serving VM, so powering that one off leaves the driver `Pending` until it returns. Prefer the pod deletion above.
- **Executors left over from an earlier run** (Pending executors after a restart): `make vm-stream-clean`.
- Never `kubectl delete` anything but the broker pod during the demo; never run `helm` or `make deploy-*` live.
