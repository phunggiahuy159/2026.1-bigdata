# deploy/: dịch vụ nền tảng trên cụm kind `bigd`

Hướng dẫn triển khai cả cụm từ đầu đến cuối. Phiên bản và tài nguyên nằm trong
[`services.yaml`](services.yaml); `tests/deploy/` kiểm tra ghim phiên bản, requests/limits và
tổng tài nguyên. Secret không nằm trong repo: `make secrets` tạo từ `.env` (mẫu ở `.env.example`).

## Dịch vụ cả kỳ

CPU và RAM là requests (limits ở `services.yaml`); `values` = đã viết và render thử bằng
`helm template`, `ước lượng` = chốt khi tới tuần cài. Mọi image dưới đây đã kiểm manifest còn kéo được.

| Dịch vụ | Tuần | Chart (ghim) | Image (ghim) | CPU | RAM | Disk | Nguồn số |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Strimzi operator | 1 | `strimzi-kafka-operator` 1.3.0 | `strimzi/operator:1.3.0` | 0.2 | 384 MiB | 0 | values |
| Kafka KRaft, 1 node controller+broker, topic operator | 1 | CR `Kafka` + `KafkaNodePool` | `strimzi/kafka:1.3.0-kafka-4.2.2` | 1.1 | 3.25 GiB | 60 GiB | values |
| MinIO standalone | 1 | `minio` 5.4.0 | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z@sha256:b6bfe723…`, `pgsty/mc:RELEASE.2026-10-18T00-00-00Z@sha256:6ecdaec7…` | 0.25 | 1 GiB | 150 GiB | values |
| Iceberg REST catalog (Lakekeeper) + PostgreSQL | 1 | `lakekeeper` 0.12.0 (kèm `groundhog2k/postgres`) | `lakekeeper/catalog:v0.13.3`, `postgres:18.6` | 0.2 | 512 MiB | 5 GiB | values |
| MongoDB | 2 | `groundhog2k/mongodb` 0.8.4 | `mongo:8.3.18` | 0.25 | 1 GiB | 20 GiB | values |
| Redis (8.10 ≥ 6.2) | 2 | `groundhog2k/redis` 2.4.8 | `redis:8.10.2` | 0.1 | 256 MiB | 2 GiB | values |
| Spark Operator | 2 | `spark-operator` 2.5.2 | `kubeflow/spark-operator/controller:2.5.2` | 0.2 | 512 MiB | 0 | values |
| Airflow (một pod `airflow standalone`, SQLite, LocalExecutor; replicas 0 mặc định) | 3 | manifest `deploy/airflow/` | `apache/airflow:3.2.2` | 0.25 | 1 GiB | 0 | values |
| Trino | 3 | `trino` 1.45.0 | `trinodb/trino:484` | 1.0 | 4 GiB | 0 | ước lượng |
| Prometheus + Grafana (không operator, không Alertmanager) | 3 | manifest `deploy/monitoring/` | `prom/prometheus:v3.17.0`, `grafana/grafana:13.2.8` | 0.15 | 384 MiB | 0 | values |
| **Tổng nền tảng** | | | | **5.25 / 12 luồng** | **16.9 GiB** | **252 GiB** | |

Tuần 1 (Kafka, MinIO, catalog): **1.75 CPU, 5.1 GiB RAM requests** (limits 5.5 CPU, 6.6 GiB), 215 GiB disk danh nghĩa.

### Kịch bản RAM (requests, ước lượng từ chart và giả định executor)

Dành 4 GiB cho OS và kind, còn khoảng 26 GiB cho workload.

| Tình huống | RAM requests | Vừa 26 GiB? |
| --- | --- | --- |
| MVP (nền tảng tuần 1-2, collector, 2 job streaming) | 14.5 GiB | có |
| Toàn bộ nền tảng + collector + 2 job streaming | 24.5 GiB | sát giới hạn |
| Như trên + một lần batch 7 GiB (driver 1 + 2 executor × 3) | 31.5 GiB | không: tắt Trino và 1 job streaming khi chạy batch |
| Thí nghiệm scaling 14 GiB (driver 2 + 3 executor × 4) | 23.9 GiB | có, nếu tắt Trino, Airflow và job streaming |

Trino (4 GiB) nên scale về 0 ngoài lúc truy vấn.

## Yêu cầu máy và RAM đo được

- zenai-cpu1: 12 luồng CPU, 30 GB RAM, Docker, kind, helm, kubectl, `uv`; Java 17 chỉ cần khi chạy test Spark cục bộ.
  Cụm kind một node tên `bigd`, thư mục dữ liệu `~/bigd/data` mount vào node ở `/bigd-data`.
- Thư mục `~/bigd/data` cần vài chục GiB trống (đĩa máy đang 86%, còn 65 GB khi đo).
- Đo ngày 2026-12-12 (một lần, ngoài giờ thu thập, đang chạy: Kafka, MinIO, catalog, MongoDB, Redis,
  Spark Operator, `stream-bronze`, `stream-detect`, serving): node kind dùng **9.2 GiB / 30.6 GiB**,
  cả máy dùng 15 GiB và còn 14 GiB khả dụng (máy còn chạy dự án khác). Trong giờ thu thập thêm
  certstream-server và collector khoảng 1 GiB. Con số requests trong bảng trên là trần để lên kế
  hoạch, mức dùng thật thấp hơn. Chạy batch hoặc thí nghiệm scaling phải báo cả nhóm và tắt bớt
  job streaming (xem bảng kịch bản ở dưới).

## Thứ tự triển khai

Chạy từ gốc repo, sau khi có `.env` (sao từ `.env.example`, đổi mọi `changeme-*`). Mỗi bước có
thể chạy lại. Lệnh làm thay đổi cụm: chỉ chạy khi cả nhóm biết.

| # | Lệnh | Việc |
| --- | --- | --- |
| 0 | `make helm-repos render-core` | thêm repo Helm, render thử mọi chart |
| 1 | `make deploy-storage` | namespace, StorageClass `bigd-data`, PV hostPath dưới `/bigd-data` (sau `make storage-dirs`) |
| 2 | `make secrets` | Secret từ `.env`; không ghi đè Secret có sẵn, từ chối giá trị rỗng hoặc `changeme-*` |
| 3 | `make deploy-kafka` | Strimzi 1.3.0 và Kafka 4.2.2 KRaft (`bigd-kafka`) |
| 4 | `make deploy-minio` | MinIO, bucket `warehouse`, `checkpoints`, `models` |
| 5 | `make deploy-catalog` rồi `make bootstrap-catalog` | Lakekeeper và PostgreSQL; bootstrap tạo warehouse `bigd` |
| 6 | `make deploy-topics` | `ct.raw`, `ct.dlq`, `ct.scored`, `alerts.v1` (file của P2 trong `ingestion/kafka/`) |
| 7 | `make deploy-mongo` `make deploy-redis` | namespace `data`, user ứng dụng `scamradar_app` |
| 8 | `make deploy-spark-operator` | Spark Operator 2.5.2, namespace `spark` |
| 9 | `make build-spark load-spark` | image `bigd/spark:3.5.9-2` nạp vào kind |
| 10 | `make build-collector load-collector deploy-certstream-server deploy-collector` | nguồn CT và collector (namespace `ingestion`) |
| 11 | `make deploy-collect-schedule` | CronJob bật/tắt thu thập 01:00-07:00 giờ VN; `make collect-on`/`collect-off` làm tay |
| 12 | `make deploy-stream-bronze` | `ct.raw` sang Iceberg `bronze.ct_certs`; `make deploy-bronze-maintenance` dọn file nhỏ |
| 13 | `make secrets-stream-detect deploy-stream-detect` | chấm điểm thời gian thực sang `alerts.v1`, MongoDB, Redis |
| 14 | `make -f serving/Makefile build-serving load-serving deploy-serving` | Streamlit (namespace `serving`); `init-mongo-indexes` tạo index |
| 15 | job batch, xem mục dưới | silver, đặc trưng, gold, chiến dịch (GraphFrames), ML và time series; Trino **không làm** (tiết kiệm RAM) |
| 16 | `make deploy-monitoring` | Prometheus và Grafana (namespace `monitoring`), dashboard `ScamRadar - vận hành`; `make grafana` mở cổng 3000 |
| 17 | `make airflow-up` / `make airflow-down` | Airflow một pod (namespace `orchestration`), mặc định tắt; DAG thử `smoke_spark_application` |

`make deploy-core` gộp bước 1 đến 7 (storage, secrets, kafka, minio, catalog, topics, mongo, redis).
Kiểm nhanh sau khi cài: `kubectl get pods -A`, `make smoke-spark` (tạo, ghi, đọc, xoá một bảng Iceberg).

### Chạy job batch (theo manifest trong `jobs/*/k8s/`)

Mỗi job chạy một lần, một driver 1g và một executor 1g; xoá SparkApplication trước lần chạy kế
tiếp. Đặt `IMG=bigd/spark:3.5.9-2` (hoặc tag riêng nếu job cần mã chưa có trong tag chung) và `DAY=2026-12-12`:

```
# silver -> đặc trưng -> gold
sed -e "s#@SPARK_IMAGE@#$IMG#" -e "s#@DAY@#$DAY#g" jobs/batch_silver/k8s/batch-silver.yaml | kubectl apply -f -
sed -e "s#@SPARK_IMAGE@#$IMG#" -e "s#@DAY@#$DAY#g" jobs/batch_features/k8s/batch-features.yaml | kubectl apply -f -
sed -e "s#@SPARK_IMAGE@#$IMG#" -e "s#@DAY@#$DAY#g" jobs/batch_features/k8s/batch-gold.yaml | kubectl apply -f -

# chiến dịch lừa đảo: silver.enrichment -> gold.campaigns (GraphFrames, checkpoint s3a://checkpoints/batch_graph)
sed -e "s#@SPARK_IMAGE@#$IMG#" -e "s#@DAY@#$DAY#g" jobs/batch_graph/k8s/batch-graph.yaml | kubectl apply -f -
kubectl -n spark delete sparkapplication batch-graph          # trước lần chạy kế tiếp

# ML và time series (P5, #36): mỗi bước là một SparkApplication, @ARGS@ là mảng JSON
sed -e "s#@SPARK_IMAGE@#$IMG#" -e 's#@NAME@#batch-ml-label#' \
    -e 's#@ARGS@#["label","--start","2026-12-11","--end","2026-12-12"]#' \
    jobs/batch_ml/k8s/batch-ml.yaml | kubectl apply -f -
kubectl -n spark delete sparkapplication batch-ml-label       # trước lần chạy kế tiếp
```

Các bước còn lại của `batch_ml` (`train`, `score`) và `batch_timeseries` dùng cùng manifest, đổi
`@NAME@` và `@ARGS@`. Bước `score` và `batch_timeseries` đọc `MONGODB_URI` từ Secret
`mongodb-app-uri` ở namespace `spark`, tạo tay từ Secret `data/mongodb-app` (không đưa mật khẩu vào
argv hay repo). Hai manifest `batch_ml` nằm ở PR #36; chạy sau khi PR đó vào `main`.

### Giám sát và Airflow (tuần 3, bản gọn)

- **Prometheus và Grafana:** `make deploy-monitoring` (Secret `grafana-admin` từ `GRAFANA_ADMIN_PASSWORD` trong `.env`,
  tạo bằng `make secrets`). Prometheus giữ 2 ngày ở emptyDir, limit 512 MiB; Grafana limit 384 MiB (255 MiB đo được ở limit 256 MiB, sát trần). Mở
  Grafana: `make grafana` rồi http://localhost:3000 (user `admin`).
- **Nguồn số đo:** pod có annotation `prometheus.io/scrape` (collector `:9100/metrics`, driver Spark
  `:4040/metrics/prometheus`) và `kafka-exporter` của Strimzi (`kafkaExporter` trong `deploy/kafka/kafka-cluster.yaml`).
  Job streaming muốn lên dashboard phải bật UI và PrometheusServlet trong `sparkConf` như
  `jobs/stream_bronze/k8s/stream-bronze.yaml` và `deploy/spark/stream-detect.yaml`
  (`spark.metrics.conf.*.sink.prometheusServlet.*`, `spark.sql.streaming.metricsEnabled`), kèm `driver.annotations`.
- **Dashboard** (`deploy/monitoring/dashboards/bigd-ops.json`, provisioned): cert/giây và DLQ của collector, tốc độ
  ghi `ct.raw` so với tốc độ xử lý, độ trễ micro-batch và inputRate của hai job streaming, số cảnh báo `alerts.v1`.
  Không có "lag theo consumer group" cho Spark vì Spark không commit offset vào Kafka; panel lag chỉ hiện khi
  có nhóm khác commit. Chưa có luật cảnh báo (không Alertmanager).
- **Airflow:** `make airflow-up` bật một pod (`airflow standalone`, limit 1.5 GiB, mở bằng
  `kubectl port-forward -n orchestration svc/airflow 8080:8080`, không xác thực, chỉ trong cụm), `make airflow-down`
  tắt. `make deploy-airflow` áp lại manifest và **đưa replicas về 0**; dùng `airflow-up` để cập nhật DAG khi đang chạy.
  DAG nằm ở `deploy/airflow/dags/` (chép vào pod bằng initContainer); DAG thật của chuỗi batch do P4 thêm.
  Quyền: ServiceAccount `airflow` chỉ tạo/xoá SparkApplication và đọc pod trong namespace `spark`.
- **RAM đo ngày 2026-12-13 (cgroup, khi chạy):** Airflow 1.1 GiB, Prometheus 58 MiB, Grafana 255 MiB (anon 187 MiB,
  còn lại là page cache), kafka-exporter 29 MiB.

### Ghi chú vận hành

- Ở cluster mode, K8s mount ConfigMap đè `/opt/spark/conf`, nên `spark-defaults.conf` trong image
  không có tác dụng. Mỗi SparkApplication phải mang block `sparkConf` (catalog `lakekeeper`,
  `spark.sql.defaultCatalog`, MinIO) sao từ `deploy/spark/smoke-iceberg.yaml`.
- Khoá S3 nằm ở Secret `spark-s3` (namespace `spark`), lấy qua biến môi trường; hiện là tài khoản gốc MinIO.
- Image nạp bằng `kind load`, nên SparkApplication dùng `imagePullPolicy: Never`; mỗi lần build lại phải `load-*`.
- Không chạy `helm test` cho Lakekeeper (Pod test dùng `curl:latest`, không có resources).
- MongoDB 8.3.13 không khởi động trên kernel 7.0 (SERVER-121912): dùng 8.3.18.
- Kết nối ứng dụng: MongoDB `mongodb://scamradar_app:<MONGODB_APP_PASSWORD>@mongodb.data.svc:27017/scamradar?authSource=scamradar`,
  Redis `redis://:<REDIS_PASSWORD>@redis.data.svc:6379/0`. Mọi khoá Redis ghi vào phải đặt TTL
  (`volatile-lru`). Secret nằm ở namespace `data`; ứng dụng ở namespace khác tạo Secret riêng.
- Catalog REST trong cụm: `http://iceberg-catalog-lakekeeper.iceberg.svc:8181/catalog`, warehouse `bigd`.
- Spark Operator, image và job thử: image `bigd/spark:3.5.9-2` (`docker/spark/`) gồm Spark 3.5.9 Java 17,
  Iceberg 1.10.1, Kafka connector 3.5.9, hadoop-aws 3.3.4, GraphFrames 0.12.3; mọi jar ghim sha256
  trong `docker/spark/jars.txt`. Thêm jar phải sửa file đó và báo cả nhóm.
- Đổi `Makefile` gốc: nhiều PR song song hay xung đột ở khối biến và `.PHONY`; kéo `main` về trước khi sửa.
