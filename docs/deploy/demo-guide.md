# Demo guide: links, what each screen shows, what to click

This guide covers the web UIs of ScamRadar VN on the three-VM k3s cluster. The spoken script is in
[`demo-script.md`](demo-script.md). Bring-up and recovery are in [`multinode.md`](multinode.md).

Never open a domain shown on screen. The dashboard shows domains defanged (`hxxps://abc[.]com`) and
has no clickable links.

## 1. How to reach the UIs

Every UI is a Kubernetes `NodePort`, so it answers on **any** VM address, on the same port.

- Use a machine that can reach the VMs: one on the same LAN as the VMs, or one in the same Tailscale
  tailnet.
- A phone or laptop outside the tailnet cannot open the links.
- Below, `<VM>` stands for the LAN or Tailscale address of any of the three VMs.

| UI | Link | Login | Runs on |
|---|---|---|---|
| Streamlit dashboard | `http://<VM>:30851` | none | serving VM |
| MinIO console | `http://<VM>:30901` | read-only user `demo`; password from the team lead | storage VM |
| Airflow | `http://<VM>:30880` | none (simple auth, demo only) | storage VM |
| Grafana | `http://<VM>:30300` | `admin`; password in Secret `grafana-admin` | storage VM |
| Prometheus (optional) | `http://<VM>:30990` | none | serving VM |

Passwords are not stored in this repository. To read the Grafana password:

```bash
kubectl get secret grafana-admin -n monitoring -o jsonpath='{.data.password}' | base64 -d; echo
```

## 2. Before the audience arrives (about 15 minutes)

1. Power on the VMs (storage, then batch, then serving). `kubectl get nodes` must show three nodes `Ready`.
2. If the VMs were off for hours, make the feed live again instead of letting it replay the gap:

   ```bash
   kubectl rollout restart deploy/certstream-server -n ingestion   # start at the current end of each CT log
   kubectl delete sparkapplication stream-detect -n spark
   # delete s3a://checkpoints/stream_detect/ (mc rm --recursive --force inside the MinIO pod), then:
   make vm-stream-resume VM_PROFILE=lite VM_MINIO_MODE=standalone
   ```

   Without this step, the CT server reads back every certificate it missed, at about 2,500 per second. The
   speed layer then falls minutes behind, and new alerts stop appearing.
3. Wait about 5 minutes, then check that each link in Section 1 opens.
   - The feed should show alerts from the last few minutes.
   - Grafana's graphs only cover the time since Prometheus started, since its data is not kept across restarts.
4. Check that all three Kafka brokers are `1/1` (`kubectl get pods -n kafka`). If one stays `0/1`, run
   `kubectl delete pod <broker> -n kafka` once. It rejoins when the VMs share a fast network.

## 3. Streamlit dashboard (`:30851`)

The left sidebar lists six pages. Suggested order and what to point at:

**Feed cảnh báo (alert feed)**: the opening page.
- *Điểm tối thiểu* (minimum score) slider and *Thương hiệu* (brand) filter: filter alerts. Try brand
  `vietcombank` or `lotte_vn`.
- The *Đưa domain đã gán nhãn tay … lên đầu* checkbox (on by default) lists hand-labelled domains first:
  phishing, then suspicious, then the newest alerts.
  - The labels come from the 200-domain sample in `data/labels/manual_labels.csv`; in the measured sample
    about one alert in five was phishing.
  - Untick it to show pure time order, which is what the speed layer produces.
- Columns:
  - *Thời điểm (UTC)*: alert time.
  - *Domain*: defanged.
  - *Thương hiệu*: brand matched.
  - *Điểm*: score from 0 to 100.
  - *Nhãn tay*: hand label.
  - *Lý do*: the rules that fired, such as `brand_typo:<brand>:d1` (one edit away from the brand),
    `brand_homoglyph:<brand>`, `keyword:…`, `risky_tld:<tld>`, `hyphens:N` and `long_label:N`.
- *Live, 1 giờ qua (Redis)* at the bottom comes from Redis, which `stream_detect` writes on every
  micro-batch:
  - top 10 suspicious domains of the last hour;
  - certificates per brand.

  Reload the page after a minute to show it changing.

**Chi tiết cảnh báo (alert detail)**: pick one alert to see its score, reasons, alert time and full
host name, and the domain's effective score.

**Chi tiết domain (domain detail)**: one MongoDB document per domain, which merges both layers.
- *Điểm hiệu lực* is the effective score: the batch score overrides the speed score when it exists.
- *Điểm speed* and *Điểm batch* show both layers side by side. This is the Lambda serving merge.
- *Nhãn tay*, *Chiến dịch* (the campaign id from GraphFrames) and *Enrichment* (DNS records, ASN and
  country from the batch layer).

**Chiến dịch (campaigns)**: clusters of look-alike domains found by GraphFrames connected components in
the nightly batch.
- Pick the largest campaign to show its domains, brands and shared hub node.
- The data is a snapshot of one real day.

**Gộp điểm speed và batch (merge)**: per domain, which layers have scored it: `both`, `speed_only`,
`batch_only`. Filter on `both` to compare the two scores side by side.

**Domain .vn**: alerts on Vietnamese domains only.

## 4. MinIO console (`:30901`): the lakehouse storage

1. Log in as `demo`. The user is read-only, so nothing can be deleted by mistake.
2. Click **Object Browser**. The buckets are:
   - `warehouse`: Iceberg tables;
   - `checkpoints`: Spark Structured Streaming checkpoints;
   - `models`: MLlib models.
3. Open `warehouse` → `iceberg/`. The Lakekeeper catalog names each table folder by UUID, not by table
   name.
   - Open the folder with the most files. That is `bronze.ct_certs`, written by `stream_bronze`.
   - `data/seen_ts_day=YYYY-MM-DD/` holds Parquet files, one folder per day partition. This is the
     partition pruning shown in the report.
   - `metadata/` holds one `*.metadata.json` per commit (snapshot), plus Avro manifest lists. This is how
     Iceberg gives atomic commits and time travel on plain object storage.
4. Open `checkpoints` → `stream_detect/` to show the offsets and state folders. Exactly-once recovery
   depends on these.

## 5. Airflow (`:30880`): the nightly batch DAG

1. Click **Dags** → `scamradar_daily`.
2. **Graph** shows seven tasks in order:
   `silver → features → gold → graph → score → campaigns → timeseries`.
   - Each task submits one Spark job as a `SparkApplication` through the Spark Operator.
   - A failed task stops the tasks after it.
3. **Code** shows the DAG source. The schedule is `0 1 * * *`, 01:00 UTC, which is 08:00 in Vietnam.
4. Do **not** trigger a run during the demo.
   - Each step needs about 3 GiB for its Spark driver and executors.
   - On the VMs a step takes minutes. Features alone took about 30 minutes.
   - Measured run times are in the report.

## 6. Grafana (`:30300`): operations

1. Log in as `admin`, then open **Dashboards** → *ScamRadar - vận hành* (operations).
2. Panels to point at:
   - *Chứng chỉ vào collector*: certificates per second into the collector.
   - *ct.raw: ghi vào Kafka và xử lý*: Kafka write rate against processing rate.
   - *Độ trễ micro-batch*: micro-batch duration.
   - *Dòng vào mỗi giây*: Structured Streaming input rate.
   - *Cảnh báo alerts.v1 trong 1 giờ*: alerts in the last hour.
   - Collector connection and freshness.
3. Metrics come from Prometheus, which scrapes the Kafka exporter and the annotated pods. In Prometheus
   (`:30990`), **Status → Targets** shows every scrape target `UP`.

## 7. Terminal views worth showing

```bash
kubectl get nodes -o wide                    # three VMs, roles by label
kubectl get pods -A -o wide | grep -E 'kafka-broker|minio|stream-detect|mongodb|serving'
```

Kafka brokers, MinIO, the Spark driver and executors, and MongoDB run on different VMs. This is the
distributed part of the demo.

## 8. Opening and closing the ports

The manifests keep these services as `ClusterIP`. For the demo they were switched to `NodePort`:

```bash
kubectl patch svc serving -n serving -p '{"spec":{"type":"NodePort","ports":[{"port":8501,"targetPort":8501,"nodePort":30851,"name":"http"}]}}'
kubectl patch svc minio-console -n minio -p '{"spec":{"type":"NodePort","ports":[{"port":9001,"targetPort":9001,"nodePort":30901,"name":"http"}]}}'
kubectl patch svc airflow -n orchestration -p '{"spec":{"type":"NodePort","ports":[{"port":8080,"targetPort":8080,"nodePort":30880,"name":"http"}]}}'
kubectl patch svc grafana -n monitoring -p '{"spec":{"type":"NodePort","ports":[{"port":3000,"targetPort":3000,"nodePort":30300,"name":"http"}]}}'
kubectl patch svc prometheus -n monitoring -p '{"spec":{"type":"NodePort","ports":[{"port":9090,"targetPort":9090,"nodePort":30990,"name":"http"}]}}'
```

- `make -f serving/Makefile deploy-serving` resets the dashboard service to `ClusterIP`; run the first
  patch again afterwards.
- After the demo, set each service back with `"type":"ClusterIP"`, or delete it and re-apply its
  manifest.
