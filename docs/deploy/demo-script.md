# Demo script (about 7 minutes, three-VM k3s cluster)

The demo runs on the three VMs and nothing else:
- terminal commands on any VM (`kubectl` works there for the normal user);
- web UIs in a laptop browser at `http://<VM address>:<port>`.

Before the audience arrives, run `~/scamradar/demo-up.sh` on a VM ([`vm-operations.md`](vm-operations.md),
Section 2).

Never open a domain shown on screen. Domains on the dashboard are defanged (`hxxps://abc[.]com`) and
there is no link to click.

| Time | Where | Do | Say |
|---|---|---|---|
| 0:00 | Terminal on a VM | `~/scamradar/status.sh` | Three VMs, one k3s cluster. Kafka has a broker on each VM. The Spark driver is on vm3; its three one-core executors are two on vm2 and one on vm3. MinIO and the CT feed are on vm1. MongoDB, Redis and Streamlit are on vm3. |
| 0:30 | Same terminal | Read the `ct.raw` line, or run `kafka-get-offsets.sh` twice ([`vm-operations.md`](vm-operations.md), Section 4) | Real certificates from public CT logs enter Kafka at hundreds per second. |
| 1:00 | Streamlit, **Feed cảnh báo** | Show the hand-labelled phishing at the top, then untick the box to show the newest alerts; scroll to **Live, 1 giờ qua (Redis)** | The speed layer scores every name in seconds-to-minutes and writes MongoDB and Redis. In our measured sample, about one alert in five is phishing; these labelled ones were checked by hand. |
| 2:30 | Streamlit, **Chi tiết domain** | Pick a labelled domain | One document merges both layers. The batch score overrides the speed score. You can see the campaign id and DNS/ASN enrichment. |
| 3:15 | Streamlit, **Chiến dịch** | Open the largest campaign | GraphFrames connected components over shared tokens, issuers and infrastructure, from the nightly batch. |
| 4:00 | MinIO console | `warehouse/iceberg/<table>/data/seen_ts_day=…` and `metadata/` | Iceberg on object storage: Parquet per day partition, and one metadata file per atomic commit. |
| 5:00 | Airflow | `scamradar_daily` → Graph, then Code | Seven nightly Spark jobs in order, each a SparkApplication. We do not run it live: each step needs about 3 GiB and takes minutes on these VMs. |
| 6:00 | Grafana | *ScamRadar - vận hành* | Certificates per second, Kafka write against processing rate, micro-batch duration, alerts per hour. |
| 6:45 | Close | | End-to-end pipeline on Kubernetes across three VMs. Detection quality is measured honestly: precision 0.21 on a random sample, and the leak-free model reaches PR-AUC 0.379. |

What to click in each UI: [`demo-guide.md`](demo-guide.md).

## If it breaks

| Symptom | Do |
|---|---|
| A Kafka broker shows `0/1` | Say Kafka keeps serving on 2 of 3 brokers (replication factor 3, `min.insync.replicas` 2), and carry on. |
| The feed has no new alert | Show the labelled alerts and the campaign page (stored data); run `kubectl logs -n spark stream-detect-driver --tail=5` to show batches running. |
| A UI does not open | Use another VM's address. Every NodePort answers on all three. |
