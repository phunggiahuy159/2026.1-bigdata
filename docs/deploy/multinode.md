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

## Việc còn lại

- Storage: thay StorageClass `bigd-data` (PV hostPath `/bigd-data/*`) bằng `local-path` của k3s, kèm ghim pod vào node giữ dữ liệu (`nodeSelector`).
- Kafka 3 broker (replication factor 3, `min.insync.replicas` 2) khi có đủ RAM; hiện 1 broker, RF=1.
- Ghim node cho từng nhóm pod theo bảng trên (`nodeSelector` hoặc affinity), kiểm tổng requests từng VM.
- Chart Helm hiện cố định cho kind (MinIO, PostgreSQL, MongoDB, Redis): kiểm lại StorageClass và `nodeSelector` trong values.
- Cập nhật `docs/benchmarks/scaling.md` bằng số đo trên cụm mới; đo độ trễ mạng Tailscale giữa các VM.
- Ngân sách RAM 26 GiB (test trong `tests/deploy`) tách thành ngân sách theo VM.
