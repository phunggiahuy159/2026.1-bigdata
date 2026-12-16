# Chạy trên nhiều máy (k3s, Tailscale) – kế hoạch

Trạng thái: **kế hoạch**, chưa cài gì. Cụm kind `bigd` vẫn là môi trường chính và chạy như cũ.
Yêu cầu của thầy: demo trên ít nhất 2 máy vật lý với nhiều VM.

## Mô hình

- 2 laptop Windows, mỗi máy 2 VM Ubuntu (VirtualBox hoặc Hyper-V), tổng 4 VM.
- k3s nhiều node; các VM nối với nhau qua Tailscale (mỗi VM cài `tailscaled`, node dùng IP `100.x`).
- Chia RAM dự kiến (theo `deploy/services.yaml`; số này là kế hoạch, chưa đo):

| VM | RAM | Chạy |
| --- | --- | --- |
| VM1 | 5 GB | k3s server, Kafka, MinIO, Lakekeeper (+ PostgreSQL catalog) |
| VM2 | 4 GB | job streaming (`stream_bronze`, `stream_detect`) |
| VM3 | 3 GB | MongoDB, Redis, Streamlit, collector |
| VM4 | 4–5 GB | batch và ML (Spark batch, Airflow khi chạy) |

## Dựng cụm và join node

1. Mỗi VM: cài Tailscale, `tailscale up`, kiểm `ping` giữa các IP `100.x`.
2. VM1: cài k3s server, ép dùng IP Tailscale:
   `curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --node-ip <ip-ts> --advertise-address <ip-ts> --flannel-iface tailscale0" sh -`
3. Lấy token ở `/var/lib/rancher/k3s/server/node-token`.
4. VM2–VM4: `INSTALL_K3S_EXEC="agent --node-ip <ip-ts> --flannel-iface tailscale0" K3S_URL=https://<ip-server-ts>:6443 K3S_TOKEN=<token> sh -`.
5. Gắn nhãn để ghim pod: `kubectl label node <vm2> role=streaming`, tương tự `storage`, `serving`, `batch`.

## Image và registry

Kind nạp image bằng `kind load`; k3s nhiều node thì mỗi node phải kéo được image. Cách đơn giản nhất:

- **Registry trong cụm**: chạy `registry:2` (Deployment + Service NodePort 5000) trên VM1; mỗi node khai báo
  mirror trong `/etc/rancher/k3s/registries.yaml` (endpoint `http://<ip-ts-vm1>:5000`, HTTP không TLS vì đi qua Tailscale).
- Hoặc **embedded registry mirror của k3s** (`--embedded-registry`, Spegel): node chia sẻ image cho nhau, nhưng vẫn cần một nơi đẩy lên đầu tiên.

Makefile đã có hai biến (mặc định giữ kind như cũ):

| Biến | Mặc định | Nhiều node |
| --- | --- | --- |
| `REGISTRY` | rỗng | `reg.local:5000/` (có dấu `/` cuối) |
| `PULL_POLICY` | `Never` | `IfNotPresent` |

Image đầy đủ là `$(REGISTRY)` + tên cũ (`bigd/spark:3.5.9-2`, `bigd/collector:<tag>`). Quy trình:

```bash
make build-spark build-collector
make push-images REGISTRY=reg.local:5000/
make smoke-spark REGISTRY=reg.local:5000/ PULL_POLICY=IfNotPresent
```

Manifest dùng placeholder `@SPARK_IMAGE@` và `@PULL_POLICY@`, thay lúc apply bằng `$(SED_IMAGE)` trong Makefile.
Phần `deploy/` đã chuyển xong; manifest và target Makefile của `jobs/*/k8s/` (ví dụ `deploy-stream-bronze`) và `orchestration/` còn `imagePullPolicy: Never` viết cứng,
chủ từng thư mục đổi sang `"@PULL_POLICY@"` và gọi `$(SED_IMAGE)` ở bước sau.

## Lưu trữ, Kafka và ghim node (biến Makefile)

Mặc định cả ba biến giữ kind như cũ; chỉ khi đặt biến mới đổi. Ví dụ cho k3s:

```bash
make deploy-core STORAGE=local-path KAFKA_REPLICAS=3 NODE_PIN=on
```

| Biến | Mặc định | Giá trị bật | Tác dụng |
| --- | --- | --- | --- |
| `STORAGE` | `bigd-data` | `local-path` | `deploy-storage` áp `deploy/storage/local-path.yaml` (3 PVC động: catalog-postgres 5Gi, mongodb 20Gi, redis 2Gi) thay PV hostPath. MinIO thêm `--set persistence.storageClass=local-path --set persistence.volumeName=null`. Kafka đổi `class: local-path` và bỏ `selector` của PV tĩnh |
| `KAFKA_REPLICAS` | `1` | `3` | 3 broker; `default.replication.factor`, `offsets.topic.replication.factor`, `transaction.state.log.replication.factor` = 3; `min.insync.replicas` và `transaction.state.log.min.isr` = 2; KafkaTopic `replicas` = 3 |
| `NODE_PIN` | `off` | `on` | nodeSelector theo nhãn `role` (bảng dưới) |

Kafka và topic được sửa bằng `sed` lúc apply (`SED_KAFKA`, `SED_TOPICS` trong Makefile), nên file nguồn không đổi
và `ingestion/kafka/topics.yaml` của P2 vẫn nguyên. Với `local-path`, PVC gắn vào node đầu tiên chạy pod, nên bật `NODE_PIN=on`
để pod không rời node chứa dữ liệu. Không dùng 3 broker khi VM1 chỉ có 5 GB: mỗi broker request 3 GiB, cần thêm VM hoặc
giảm request.

Nhãn node và pod được ghim (`kubectl label node <vm> role=<giá trị>`):

| `role` | Pod | Cách ghim |
| --- | --- | --- |
| `storage` | Kafka (broker, kafkaExporter), MinIO, Lakekeeper, PostgreSQL catalog | `affinity` trong KafkaNodePool/kafkaExporter (Strimzi không có nodeSelector); `deploy/pin/minio.yaml`, `deploy/pin/iceberg-catalog.yaml` |
| `serving` | MongoDB, Redis, collector, Streamlit | `deploy/pin/mongodb.yaml`, `redis.yaml`; collector qua `PIN_SERVING_POD` |
| `streaming` | SparkApplication stream (`stream-detect`, `stream-bronze`) | `spec.nodeSelector` qua `PIN_STREAMING` |
| `batch` | SparkApplication batch/ML, smoke, Airflow | `spec.nodeSelector` qua `PIN_BATCH`; Airflow qua `PIN_BATCH_POD` |

Kiểm đã làm (không đụng cụm): `make -n` với mặc định ra lệnh như cũ, trừ các `sed -e ''` không đổi nội dung;
`helm template` MinIO, Lakekeeper (Deployment, PostgreSQL, Job), MongoDB, Redis đều có `nodeSelector` đúng role khi dùng `deploy/pin/*.yaml`;
test trong `tests/deploy/test_multinode.py` chạy phần `sed` của từng target và đọc lại YAML.

**Việc tiếp theo cho chủ từng thư mục** (chưa làm, ngoài phạm vi P1):

- P2: `deploy-stream-bronze`, `deploy-bronze-maintenance` thêm `$(PIN_STREAMING)` (bronze-maintenance dùng `$(PIN_BATCH)`) cạnh `$(SED_IMAGE)`; collector đã ghim bằng Makefile.
- P3, P4, P5: các target `deploy-*` của job gọi `$(SED_IMAGE) $(PIN_STREAMING)` hoặc `$(PIN_BATCH)` (job batch, ML, graph).
- P5: Deployment Streamlit thêm `nodeSelector: {role: serving}` (hoặc `sed $(PIN_SERVING_POD)` ở target deploy).
- Trong `SparkApplication`, `spec.nodeSelector` áp cho driver và executor; chưa kiểm trên cụm thật.

## Việc còn lại

- Dựng thật k3s trên VM, kiểm `STORAGE=local-path`, `KAFKA_REPLICAS=3` và registry (chưa chạy trên cụm nào).
- Prometheus, Grafana, Spark Operator, Strimzi operator chưa ghim (chạy ở node nào cũng được); quyết định đặt ở VM1.
- Cập nhật `docs/benchmarks/scaling.md` bằng số đo trên cụm mới; đo độ trễ mạng Tailscale giữa các VM.
- Ngân sách RAM 26 GiB (test trong `tests/deploy`) tách thành ngân sách theo VM.
