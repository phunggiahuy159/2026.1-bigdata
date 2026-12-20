# Chạy trên nhiều máy (k3s, Tailscale) – kế hoạch

Trạng thái: cụm k3s 3 VM đã dựng và chạy speed layer ngày 19/12 (xem mục "Sự cố khi dựng thật"); batch layer đã chạy một lần, trừ bước chấm điểm ML. Cụm kind `bigd` vẫn là môi trường phát triển.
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

Bản gõ tay dưới đây là nền; quy trình đầy đủ cho cụm demo 3 VM (script, `make vm-*`) ở mục "Cụm thật 3 VM" bên dưới.

1. Mỗi VM: cài Tailscale, `tailscale up`, kiểm `ping` giữa các IP `100.x`.
2. VM1: cài k3s server, ép dùng IP Tailscale:
   `curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="server --node-ip <ip-ts> --advertise-address <ip-ts> --flannel-iface tailscale0" sh -`
3. Lấy token ở `/var/lib/rancher/k3s/server/node-token`.
4. VM2–VM4: `INSTALL_K3S_EXEC="agent --node-ip <ip-ts> --flannel-iface tailscale0" K3S_URL=https://<ip-server-ts>:6443 K3S_TOKEN=<token> sh -`.
5. Gắn nhãn để ghim pod, mỗi vai một khoá nên một node mang được nhiều vai: `kubectl label node <vm2> bigd.role/streaming=true bigd.role/serving=true`, tương tự `bigd.role/storage=true`, `bigd.role/batch=true`.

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
| `NODE_PIN` | `off` | `on` | nodeSelector theo nhãn `bigd.role/<vai>=true` (bảng dưới) |

Kafka và topic được sửa bằng `sed` lúc apply (`SED_KAFKA`, `SED_TOPICS` trong Makefile), nên file nguồn không đổi
và `ingestion/kafka/topics.yaml` của P2 vẫn nguyên. Với `local-path`, PVC gắn vào node đầu tiên chạy pod, nên bật `NODE_PIN=on`
để pod không rời node chứa dữ liệu. Ở `PROFILE=default` mỗi broker request 3 GiB nên không đủ RAM cho 3 broker trên 3 VM nhỏ;
dùng `PROFILE=demo` (broker 1 GiB, xem mục Kafka phân tán dưới đây).

Nhãn node và pod được ghim. Mỗi vai một khoá `bigd.role/<vai>` với giá trị `true` (`kubectl label node <vm> bigd.role/<vai>=true`),
nên node có thể mang nhiều vai (VM2 vừa `streaming` vừa `serving`). Kafka dùng affinity `Exists` trên khoá đó, các pod khác dùng nodeSelector:

| Nhãn | Pod | Cách ghim |
| --- | --- | --- |
| `bigd.role/storage` | Kafka (1 broker, kafkaExporter), MinIO, Lakekeeper, PostgreSQL catalog | `affinity` trong KafkaNodePool/kafkaExporter (Strimzi không có nodeSelector); `deploy/pin/minio.yaml`, `deploy/pin/iceberg-catalog.yaml` |
| `bigd.role/kafka` | Kafka broker khi `KAFKA_REPLICAS>1` và `NODE_PIN=on` (gắn cho cả 3 VM; thay `storage` cho broker, kafkaExporter vẫn ở `storage`) | `affinity` trong KafkaNodePool: `nodeAffinity` theo nhãn và `podAntiAffinity` bắt buộc theo `kubernetes.io/hostname` |
| `bigd.role/serving` | MongoDB, Redis, Streamlit | `deploy/pin/mongodb.yaml`, `redis.yaml` |
| (không nhãn) | collector | không ghim cứng: `podAffinity` preferred cạnh `certstream-server` và toleration 30 giây, xem "Chuyển node khi VM chết" |
| `bigd.role/streaming` | SparkApplication stream (`stream-detect`, `stream-bronze`) | `driver.nodeSelector` và `executor.nodeSelector` qua `PIN_STREAM` (không dùng `spec.nodeSelector`, xem bên dưới) |
| `bigd.role/batch` | SparkApplication batch/ML, smoke, Airflow | `spec.nodeSelector` qua `PIN_BATCH`; Airflow qua `PIN_BATCH_POD` |

Kiểm đã làm (không đụng cụm): `make -n` với mặc định ra lệnh như cũ, trừ các `sed -e ''` không đổi nội dung;
`helm template` MinIO, Lakekeeper (Deployment, PostgreSQL, Job), MongoDB, Redis đều có `nodeSelector` đúng nhãn khi dùng `deploy/pin/*.yaml`;
test trong `tests/deploy/test_multinode.py` chạy phần `sed` của từng target và đọc lại YAML.

**Việc tiếp theo cho chủ từng thư mục** (chưa làm, ngoài phạm vi P1):

- P2: `deploy-stream-bronze`, `deploy-bronze-maintenance` thêm `$(PIN_STREAMING)` (bronze-maintenance dùng `$(PIN_BATCH)`) cạnh `$(SED_IMAGE)`; collector đã ghim bằng Makefile.
- P3, P4, P5: các target `deploy-*` của job gọi `$(SED_IMAGE) $(PIN_STREAMING)` hoặc `$(PIN_BATCH)` (job batch, ML, graph).
- P5: Deployment Streamlit thêm `nodeSelector: {bigd.role/serving: "true"}` (hoặc `sed $(PIN_SERVING_POD)` ở target deploy).
- Webhook Spark Operator 2.5.2 từ chối `nodeSelector` đặt đồng thời ở `spec` và ở `driver`/`executor` ("node selector cannot be defined at both SparkApplication and Driver/Executor"). Job batch chỉ dùng `spec.nodeSelector` (áp cho driver và executor); `stream-detect` và `stream-bronze` cần ghim riêng nên đặt hết xuống driver và executor. Test `tests/deploy/test_executors.py` kiểm không manifest nào sau `sed` có cả hai.

## Máy ít RAM: PROFILE=demo

Mục tiêu: tổng RAM các VM khoảng 8 GB cho phần luôn chạy. `PROFILE` mặc định là `default` (giữ như cũ);
`PROFILE=demo` đổi tài nguyên lúc apply, không sửa file của P2–P5:

```bash
make deploy-core deploy-spark-operator PROFILE=demo
make deploy-stream-detect PROFILE=demo   # speed layer, luôn chạy
```

**Các số dưới đây là giới hạn (limits) khai trong manifest, chưa phải số đo.** Chúng là giá trị đặt để thử; số đo thật
làm ở bước chạy thử trên kind nhiều node. Các mức nhỏ hơn chưa được thử dưới tải nên có thể bị OOMKilled.

| Thành phần | `default` | `demo` | Cách đổi |
| --- | --- | --- | --- |
| Kafka broker (heap) | 3 GiB (heap 1536m) | 1 GiB (heap 512m) | `sed` KafkaNodePool (`KAFKA_DEMO_SED`) |
| MinIO | 2 GiB | 512 MiB | `deploy/profile/demo/minio.yaml` |
| MongoDB (WiredTiger cache) | 1.5 GiB (0.5 GB) | 768 MiB (0.25 GB); đo: mongod khoảng 264 MiB, mỗi probe sinh thêm một mongosh khoảng 150 MB (512 MiB từng bị OOMKilled khi probe dồn lại) | `mongodb.yaml` |
| Redis (`maxmemory`) | 512 MiB (320mb) | 192 MiB (128mb) | `redis.yaml` |
| Lakekeeper | 512 MiB | 256 MiB | `iceberg-catalog.yaml` |
| PostgreSQL catalog | 512 MiB | 256 MiB | `iceberg-catalog.yaml` |
| Spark Operator controller / webhook | 1 GiB / 512 MiB | 512 MiB / 256 MiB | `spark-operator.yaml` |
| Strimzi operator, kafka-exporter, topic operator | 384 / 128 / 256 MiB | không đổi | |
| `stream-detect` (driver + executor, cả overhead) | 1152 + 2048 MiB | 1152 + 2560 MiB (executor 2 core, 1g + 1536m) | `PROFILE_SPARK`, `PROFILE_DETECT` |
| `stream-bronze` (driver + executor) | 1024 + 2048 MiB | không đổi | |
| Job batch | heap 1g | heap 768m, overhead giữ nguyên | `PROFILE_SPARK` trong `$(SED_IMAGE)` |

Tổng giới hạn tính bằng `tests/deploy/test_profile_demo.py` từ chính các file trên: nền tảng
**10,5 GiB (default) so với 4,2 GiB (demo)**; thêm `stream-detect` (speed layer) thì demo là **8,1 GiB**; thêm cả `stream-bronze` là **11,1 GiB** (đã gồm MongoDB 768Mi, nâng từ 512Mi sau khi bị OOMKilled; số cũ 7,8 và 10,8 GiB).
Vì vậy phần luôn chạy là nền tảng cộng `stream-detect` (khoảng 8 GiB), còn `stream-bronze`, batch, Grafana và Airflow chỉ bật khi trình diễn
(bảng dưới). Test kiểm: nền tảng ≤ 5 GiB, nền tảng cộng `stream-detect` ≤ 8,25 GiB, có thêm `stream-bronze` ≤ 11,25 GiB, và `default` không đổi.

DAG `scamradar_daily` (P4) đọc `SPARK_PROFILE` (`default` hoặc `demo`; `demo` đặt heap driver và executor 768m, overhead giữ nguyên) và `MIN_AVAILABLE_MB` (mặc định 8192) từ env.
Khi `PROFILE=demo`, `make deploy-airflow` đặt `SPARK_PROFILE=demo` và `MIN_AVAILABLE_MB=$(DEMO_MIN_AVAILABLE_MB)` (mặc định 2048, hợp với VM batch khoảng 3 GiB; đổi bằng `DEMO_MIN_AVAILABLE_MB=3000`);
mặc định giữ `default` và 8192. Heap 768m chưa được thử dưới tải trong `docs/benchmarks/batch.md`.

`make deploy-stream-detect PROFILE=demo` bật `PREFILTER=1` cho `stream-detect` (bộ lọc `rlike` phía JVM trước UDF, `docs/benchmarks/streaming.md`; mặc định `PREFILTER=0`).
Số đo của PREFILTER là local mode, chưa chạy trên cụm; lần chạy lại `bigd-mn` sẽ kiểm cùng với executor heap 1g và Airflow.

DAG `scamradar_daily` (P4) ghim driver và executor vào node `bigd.role/batch` khi có env `SPARK_NODE_PIN=on` (mặc định `off`). Khi `NODE_PIN=on`, `make deploy-airflow` đặt `SPARK_NODE_PIN=on` trong `deploy/airflow/airflow.yaml`; mặc định giữ `off`.

**Nhiều executor cho job batch (DAG `scamradar_daily`).** Env `SPARK_EXECUTORS=N` (mặc định 1, như cũ). Khi N lớn hơn 1, DAG đặt `executor.instances = N` và
`executor.affinity` kiểu `podAntiAffinity` `preferredDuringSchedulingIgnoredDuringExecution` (weight 100, `topologyKey: kubernetes.io/hostname`,
`matchLabels: {spark-role: executor}`), nên executor được rải lên các node khác nhau nhưng vẫn chạy khi thiếu node. Giới hạn (limits) khai trong spec, chưa đo dưới tải:

| Cấu hình | Driver (heap + overhead) | Mỗi executor (heap + overhead) | Tổng một job |
| --- | --- | --- | --- |
| `default`, 1 executor | 1 GiB + 384m (ML: 1 GiB + 768m) | 1 GiB + 1 GiB | 3,4 GiB (ML: 3,8 GiB) |
| `demo`, 1 executor | 768m + 384m (ML: 768m + 768m) | 768m + 1 GiB | 2,9 GiB (ML: 3,3 GiB) |
| `demo`, 2 executor | 768m + 384m (ML: 768m + 768m) | 512m + 1 GiB | 4,1 GiB (ML: 4,5 GiB) |

Với 2 executor ở `demo`, heap mỗi executor giảm từ 768m xuống 512m để tổng một job (bước ML, tệ nhất) không quá 4,5 GiB. Overhead executor giữ 1 GiB vì 512m từng bị
`OOMKilled` (`docs/benchmarks/batch.md`). Heap 512m chưa được thử dưới tải; mức OOMKilled đã ghi là heap 1g với overhead 512m, nên đây là mức thử, không phải mức đã chứng minh.

**Biến Makefile `SPARK_EXECUTORS` và `STREAM_EXECUTORS`** (cùng mặc định 1, lệnh `make -n` y như cũ). Khi N lớn hơn 1, `sed` lúc apply đặt `executor.instances = N` và thêm `executor.affinity`
đúng quy ước của DAG (`podAntiAffinity` `preferredDuringSchedulingIgnoredDuringExecution`, weight 100, `topologyKey: kubernetes.io/hostname`, `matchLabels: {spark-role: executor}`).
`sed` chỉ sửa trong khối `executor:` ở mọi mức thụt lề (kể cả `ScheduledSparkApplication` `bronze-maintenance`, nơi khối này nằm trong `spec.template`); driver và phần khác không đổi.

| Biến | Áp cho | Cách nối vào target |
| --- | --- | --- |
| `SPARK_EXECUTORS` | job batch và ML (mọi target dùng `$(SED_IMAGE)`: `smoke-spark`, manifest `jobs/batch_*`, `batch_ml`) | nằm sẵn trong `$(SED_IMAGE)`, nên target của P3–P5 không phải sửa |
| `STREAM_EXECUTORS` | `deploy-stream-detect`, `deploy-stream-bronze` | biến theo target (`deploy-stream-detect deploy-stream-bronze: EXEC_N = $(STREAM_EXECUTORS)`); hai target này bỏ qua `SPARK_EXECUTORS` |
| `SPARK_EXECUTORS` | `deploy-airflow` | truyền vào env `SPARK_EXECUTORS` của pod Airflow để DAG làm tương tự cho job nó tạo |

Với `PROFILE=demo` và `SPARK_EXECUTORS>1`, heap executor batch xuống 512m (như DAG), overhead giữ nguyên; `STREAM_EXECUTORS>1` không đổi heap executor `stream-detect`.
Ví dụ: `make deploy-airflow PROFILE=demo SPARK_EXECUTORS=2`, `make deploy-stream-detect PROFILE=demo STREAM_EXECUTORS=2`.
Test (`tests/deploy/test_executors.py`) chạy `sed` trên mọi manifest `jobs/*/k8s`, `smoke-iceberg` và `stream-detect`, kiểm mặc định không đổi và N=2 chỉ đổi `instances` và `affinity`.

Mỗi executor thêm vào cộng thêm giới hạn RAM (tính từ manifest, chưa đo dưới tải); số core và RAM mỗi executor `stream-detect` khi `STREAM_EXECUTORS=2` do P3 quyết (mục "Quyết định của P3" bên dưới):

| Job | Mỗi executor, `default` | Mỗi executor, `demo` | Ghi chú |
| --- | --- | --- | --- |
| batch, ML (`SPARK_EXECUTORS`) | 1g + 1g = 2 GiB | 512m + 1g = 1,5 GiB (khi N>1; 768m + 1g khi N=1) | driver không đổi |
| `stream-detect` (`STREAM_EXECUTORS`) | 1g + 1g = 2 GiB, 1 core | 1g + 1536m = 2,5 GiB, 2 core | `STREAM_EXECUTORS=2`: 2 executor, mỗi cái 1 core, 1g + 1280m = 2,25 GiB; +2,0 GiB, nền tảng + `stream-detect` khoảng 9,8 GiB, vượt ngân sách 8 GiB nếu cùng một máy |
| `stream-bronze` (`STREAM_EXECUTORS`) | 1536m + 512m = 2 GiB | như `default` | thêm một executor: +2 GiB |

### Quyết định của P3: `stream-detect` với `PROFILE=demo STREAM_EXECUTORS=2`

Mỗi executor **1 core** (`cores: 1`, `coreLimit: "1"`, tổng vẫn 2 core), heap **1g**, `memoryOverhead` **1280m**, giới hạn 2304 MiB mỗi executor.
Một executor (`STREAM_EXECUTORS=1`) giữ nguyên 2 core, 1g + 1536m. Cấu hình nằm ở `DEMO_DETECT_MULTI_SED` trong `Makefile`; mặc định (`default`, hoặc `demo` với một executor) không đổi, test ở `tests/deploy/test_executors.py`.

Lý do, từ lịch sử OOMKilled của bảng "lần chạy thử cuối" (working set là số `docker stats` ghi lúc đó):

| Cấu hình đã chạy | Giới hạn | Kết quả | Working set |
| --- | ---: | --- | --- |
| 1 core, 768m + 768m | 1536 MiB | OOMKilled sau khoảng 2,5 phút | 1530 MiB |
| 1 core, 1g + 768m | 1792 MiB | OOMKilled sau khoảng 10 phút | 1689, rồi 1748 MiB (tăng 59 MiB trong 3 phút) |
| 2 core, 1g + 1g | 2048 MiB | OOMKilled 4 lần trong 10 phút | không ghi |
| 2 core, 1g + 1536m | 2560 MiB | không lỗi trong 8 phút | tối đa 2078 MiB |

- Heap giữ 1g: 768m đã bị OOMKilled, và heap không được thử nhỏ hơn dưới tải. Với hai executor, mỗi cái giữ khoảng một nửa state, nhưng chưa có số đo cho thấy heap nhỏ hơn đủ, nên không giảm.
- Phần chưa phải heap (overhead) theo số worker Python: working set 1 core khoảng 1750 MiB, 2 core 2078 MiB, nên một worker Python thêm khoảng 330 MiB (hai lần đo khác cấu hình, chỉ là ước lượng). Executor 1 core nên cần ít hơn mức 1536m của 2 core.
- 1g + 768m (1792 MiB) bị OOMKilled khi working set 1 core đã 1748 MiB và còn tăng. Cần chừa chỗ trống tương đương mức đã sống được của 2 core (2560 - 2078 = 482 MiB). 1750 + 482 cho 2232 MiB, nên chọn 1g + 1280m = 2304 MiB (chỗ trống khoảng 550 MiB). 1g + 1g (2048 MiB) rẻ hơn 256 MiB mỗi executor nhưng chỉ chừa khoảng 300 MiB trong khi working set đang tăng, nên không chọn.
- Độ lớn là suy luận từ số cũ, **chưa chạy** (không có cụm khi viết mục này). Lần chạy thử tới cần kiểm 1g + 1280m không OOMKilled trong ít nhất 15 phút và đo working set.
- Partition: `ct.raw` 6 partition (`ingestion/kafka/topics.yaml`), `spark.sql.shuffle.partitions` 6 (số state store, không đổi khi có checkpoint). Hai executor 1 core chạy 2 task cùng lúc, mỗi executor ba partition; đủ cho 2 executor, và 6 partition còn cho phép tối đa 6 core. Thêm executor thứ ba không có tác dụng chia việc quá 6 task, và chưa có nhu cầu.

RAM của `stream-detect` (limit, MiB):

| | Driver | Executor | Tổng |
| --- | ---: | ---: | ---: |
| `STREAM_EXECUTORS=1`, demo (như cũ) | 1152 | 1 x 2560 (2 core) | 3712 (3,6 GiB) |
| `STREAM_EXECUTORS=2`, demo | 1152 | 2 x 2304 (1 core mỗi cái) | 5760 (5,6 GiB) |
| tăng | 0 | +2048 | **+2048 (+2,0 GiB)** |

Nền tảng + `stream-detect` thành khoảng 9,8 GiB (trước 7,8 GiB), vượt ngân sách 8 GiB nếu chạy trên một máy. Với 3 VM ghim `streaming` cả VM2 và VM3, anti-affinity `preferred` rải hai executor ra hai VM: VM2 giữ driver + một executor (3456 MiB), VM3 một executor (2304 MiB), nên mức tăng rơi vào VM3 chứ không vào VM2. Nếu cả hai executor vẫn lên cùng VM2 (affinity chỉ là ưu tiên) thì VM2 cần 5760 MiB cho `stream-detect` và sẽ thiếu RAM.

**`stream-bronze`: deploy với `STREAM_EXECUTORS=1`.** Thêm executor tốn +2 GiB (1536m + 512m), mức đã sửa sau OOMKilled (`docs/benchmarks/ingestion.md`), trong khi bronze trigger 60 giây, tối đa 20.000 offset mỗi batch chỉ ghi file Iceberg và chưa có số đo cho thấy một executor là nút thắt. Tăng executor cho bronze chỉ nên làm khi `kubectl logs` hoặc Spark UI cho thấy batch dài hơn trigger; chưa đo. Dùng 2 executor cho `stream-detect` (nút thắt đã đo), 1 cho `stream-bronze`.

Affinity chỉ là ưu tiên (`preferred`), nên khi thiếu node hoặc thiếu RAM executor vẫn lên cùng node; ghim vai (`NODE_PIN=on`) vẫn do `nodeSelector` quyết định, nên các executor của job `stream-*` chỉ trải trên những node mang nhãn `bigd.role/streaming`.

Giữ nguyên có lý do: executor `stream-bronze` 1536m + 512m là mức đã sửa sau khi bị OOMKilled ở 1g (`docs/benchmarks/ingestion.md`);
overhead executor batch 1g vì 512m đã bị OOMKilled (`docs/benchmarks/batch.md`). Controller Spark Operator 512Mi từng
bị OOMKilled khi hai job nộp cùng lúc, nên ở demo nộp từng job một.

**Đánh đổi về Strimzi entity operator.** CR Kafka hiện chỉ có `topicOperator` (không có user operator, vì listener `plain` không dùng KafkaUser),
nên đã không tốn RAM cho user operator. Bỏ nốt topic operator (256 MiB) sau khi `make deploy-topics` xong là khả thi:
xoá khối `entityOperator` khỏi CR; đổi lại các KafkaTopic không còn được đối soát (sửa partition hay retention phải làm bằng tay),
nên chưa làm mặc định.

### Phương án 3 VM

| VM | Vai | Chạy (giới hạn) | Tổng |
| --- | --- | --- | --- |
| VM1 | k3s server và storage (`bigd.role/storage`) | Strimzi 384, Kafka 1024, kafka-exporter 128, topic operator 256, MinIO 512, Lakekeeper 256, PostgreSQL 256, Spark Operator 512 + 256 | khoảng 3,5 GiB |
| VM2 | streaming và serving (`bigd.role/streaming`, `bigd.role/serving`) | MongoDB 768, Redis 192, `stream-detect` 3712; Streamlit và collector (chưa tính, P2 và P5 đặt limit) | khoảng 4,6 GiB, 7,6 GiB khi bật `stream-bronze` (3072) |
| VM3 | batch (`bigd.role/batch`) | một job batch (driver 768m + 384m, executor 768m + 1g) 2,9 GiB | 2,9 GiB khi chạy |

Cộng giới hạn của VM1 và VM2 là 8,1 GiB (chưa gồm hệ điều hành, k3s, Streamlit, collector), nên "8 GB tổng" chỉ đúng
nếu các VM còn rất ít dư; cần đo thật. Kubelet và k3s mỗi VM cũng tốn RAM, chưa đo.

Chỉ bật khi trình diễn: `stream-bronze` (+3,0 GiB; thiếu nó thì `ct.raw` không được ghi vào Iceberg bronze), job batch và ML trên VM3, Airflow (1,5 GiB, `make airflow-up`), Prometheus và Grafana
(`make deploy-monitoring`, 0,9 GiB tổng limit), thu thập CT (`make collect-on`).

### Kafka phân tán (3 broker trên 3 VM)

Khi `KAFKA_REPLICAS>1` (và `PROFILE=demo` để mỗi broker 1 GiB), `SED_KAFKA` chỉnh CR Kafka như sau; với `KAFKA_REPLICAS=1` (kind mặc định) lệnh `make -n` ra y như cũ.

- KRaft 3 node vừa controller vừa broker (`roles: [controller, broker]`), replication factor 3, `min.insync.replicas` 2, KafkaTopic `replicas` 3.
- **Rack awareness:** `spec.kafka.rack.topologyKey: kubernetes.io/hostname`; Strimzi đặt `broker.rack` theo tên node nên 3 bản sao của mỗi partition nằm ở 3 node.
  Init container của broker cần đọc nhãn node: chart Strimzi 1.3.0 đã có ClusterRole `strimzi-kafka-broker` (verb `get` trên `nodes`) và operator được tạo ClusterRoleBinding
  (`clusterrolebindings` trong `strimzi-cluster-operator-global`); `values.yaml` của ta không tắt `createGlobalResources`, nên không cần thêm RBAC. Test kiểm hai quyền này qua `helm template`.
- **Ghim (`NODE_PIN=on`):** broker dùng nhãn `bigd.role/kafka` (gắn cho cả 3 VM: `kubectl label node <vm> bigd.role/kafka=true`) thay cho `storage`, kèm `podAntiAffinity` bắt buộc theo `kubernetes.io/hostname`
  nên mỗi node đúng một broker; nếu chỉ có hai node mang nhãn, broker thứ ba ở trạng thái Pending (đúng ý). kafkaExporter vẫn ghim `storage`.
- Với `STORAGE=local-path` mỗi broker có PVC riêng trên node của nó (60 Gi theo CR; giảm `size` nếu đĩa VM nhỏ).
- Cụm kind `bigd-mn`: cả 3 node có nhãn `bigd.role/kafka`; `make mn-deploy MN_KAFKA_REPLICAS=3` bật 3 broker (mặc định 1 để tiết kiệm RAM; thêm khoảng 2 GiB).

Bảng RAM 3 VM khi 3 broker (`PROFILE=demo`, giới hạn; mỗi VM thêm một broker 1 GiB, VM1 vốn đã có một):

| VM | Một broker | Ba broker |
| --- | --- | --- |
| VM1 (k3s server, storage) | khoảng 3,5 GiB | khoảng 3,5 GiB (broker đã tính) |
| VM2 (streaming, serving) | khoảng 4,3 GiB (7,3 khi bật `stream-bronze`) | khoảng 5,3 GiB (8,3 khi bật `stream-bronze`) |
| VM3 (batch) | khoảng 2,9 GiB khi chạy batch | khoảng 3,9 GiB (broker 1 + batch 2,9) |
| Nền tảng + `stream-detect` | 7,8 GiB | 9,8 GiB, vượt ngân sách 8 GiB đã đặt cho profile demo |

Nghĩa là 3 broker chỉ vừa khi mỗi VM còn khoảng 1 GiB dư; chưa đo trên VM thật.

**Kịch bản demo chịu lỗi: tắt VM3.** Chuẩn bị: 3 VM chạy, `collect-on`, `stream-detect` chạy. Các lệnh dưới đây chạy trên cụm k3s thật (kubeconfig mặc định của VM1); chưa thử trên máy nào.

1. Trạng thái ban đầu: `kubectl exec -n kafka bigd-kafka-broker-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic ct.raw`
   cho mỗi partition `Replicas` gồm 3 broker và `Isr` đủ 3. Xác nhận 3 pod ở 3 node: `kubectl get pods -n kafka -o wide -l strimzi.io/pool-name=broker`.
2. Tắt VM3 (tắt máy ảo). Sau khoảng 30 giây (`replica.lag.time.max.ms` mặc định 30 s) chạy lại lệnh `--describe`: `Isr` của `ct.raw` còn 2 broker trên mỗi partition;
   dùng `--under-replicated-partitions` để liệt kê. Partition có leader ở VM3 được bầu lại sang broker khác.
3. Collector vẫn ghi: offset của `ct.raw` tăng (`kubectl exec -n kafka bigd-kafka-broker-0 -- bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic ct.raw` hai lần cách nhau 30 giây), `min.insync.replicas=2` vẫn thoả với 2 broker.
4. `stream-detect` vẫn chạy: `kubectl get sparkapplication stream-detect -n spark` ở `RUNNING`, MongoDB `scamradar.alerts` vẫn tăng. Batch (VM3) tạm ngừng; không ảnh hưởng speed layer.
5. Bật lại VM3: node `Ready`, pod broker thứ ba chạy lại, và sau khi bắt kịp, `Isr` về 3 broker (`--under-replicated-partitions` trống).

**Giới hạn:** chịu được mất 1 trong 3 VM. Nếu tắt cả laptop chạy VM1 và VM3 thì mất 2/3 broker: quorum KRaft (cần 2 trong 3) và `min.insync.replicas=2` đều không còn, nên `ct.raw` ngừng nhận ghi
và `stream-detect` đứng cho đến khi bật lại. Lúc đó VM1 còn MinIO, Lakekeeper (dữ liệu bronze) nhưng không có Kafka. Ngoài ra MinIO, MongoDB, Redis vẫn là một bản duy nhất (VM1 hoặc VM2): chỉ Kafka được nhân bản.

## Chạy thử nhiều node trên kind (cụm bigd-mn)

Cụm thử `bigd-mn` gồm 1 control-plane và 2 worker, nhãn giống phương án 3 VM (`deploy/kind/bigd-mn.yaml`):
control-plane bỏ taint và mang `bigd.role/storage`; worker 1 mang `streaming` và `serving`; worker 2 mang `batch`.
StorageClass `local-path` (`deploy/kind/local-path-storageclass.yaml`, provisioner `rancher.io/local-path` có sẵn trong kind)
chỉ có ở cụm thử, để `STORAGE=local-path` chạy như trên k3s.

**An toàn:** mọi target `mn-*` dùng kubeconfig riêng `~/bigd/kube/config-mn` (`kind --kubeconfig`, `KUBECONFIG=` cho kubectl và helm).
Không đụng cụm `bigd` và `~/bigd/kube/config`. Khi gõ tay lệnh kubectl, luôn đặt `KUBECONFIG=~/bigd/kube/config-mn` ngay trước lệnh
(không `export` cho cả phiên) để lỡ quên thì lệnh không rơi sang cụm khác.

| Target | Việc |
| --- | --- |
| `make mn-up` | kiểm `MemAvailable` ≥ 14 GB (nhỏ hơn thì không tạo), tạo cụm, bỏ taint, thêm StorageClass `local-path` |
| `make build-spark build-collector`, `make -f serving/Makefile build-serving`, rồi `make mn-load` | nạp image Spark, collector và `bigd/serving` vào cả 3 node bằng `kind load` (không cần registry); tag serving do `serving/Makefile` quyết định |
| `make mn-deploy` | `deploy-core deploy-spark-operator secrets-stream-detect deploy-stream-detect deploy-certstream-server deploy-collector` với `PROFILE=demo STORAGE=local-path NODE_PIN=on PULL_POLICY=IfNotPresent` |
| `make mn-status` | `kubectl get pods -A -o wide` trên cụm thử |
| `make mn-down` | xoá cụm `bigd-mn` |

Quy trình thử (làm khi người vận hành cho phép; mọi bước dưới chưa chạy):

1. `make mn-up`, rồi `make build-spark build-collector`, `make -f serving/Makefile build-serving` và `make mn-load`.
2. `make mn-deploy` (tương đương `deploy-core` với `PROFILE=demo STORAGE=local-path NODE_PIN=on`, thêm Spark Operator, `stream-detect`, certstream-server và collector). Cần `.env` cho `make secrets`.
3. Bật thu thập: `KUBECONFIG=~/bigd/kube/config-mn make collect-on`, để chạy khoảng 10 phút.
4. Đo RAM từng node: `docker stats --no-stream bigd-mn-control-plane bigd-mn-worker bigd-mn-worker2`; so với bảng 3 VM (VM1 khoảng 3,5 GiB, VM2 khoảng 4,3 GiB, theo giới hạn) và `docker stats` toàn máy.
5. Kiểm pod nằm đúng node: `make mn-status` (cột NODE): Kafka, MinIO, Lakekeeper, PostgreSQL ở `bigd-mn-control-plane`; MongoDB, Redis, collector, driver và executor `stream-detect` ở `bigd-mn-worker`.
6. Kiểm có cảnh báo vào MongoDB (chạy trong pod, mật khẩu không in ra):
   `KUBECONFIG=~/bigd/kube/config-mn kubectl exec -n data statefulset/mongodb -- sh -c 'mongosh --quiet -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --eval "db.getSiblingDB(\"scamradar\").domains.countDocuments()"'`
   (tên database `scamradar` theo `deploy/mongodb/values.yaml`; số lớn hơn 0 là có dữ liệu, lấy mẫu chỉ in domain dạng vô hiệu hoá khi ghi vào báo cáo).
7. `make mn-down`.

Ghi vào `docs/benchmarks/scaling.md` số `docker stats` theo node, pod nào bị OOMKilled hoặc Pending, và thời gian từ `mn-up` đến khi `stream-detect` chạy.
Hạn chế của cách thử này: các node là container trên cùng một máy nên không đo được độ trễ mạng giữa máy; `stream-bronze`, Airflow và Grafana không bật (chỉ khi trình diễn).

## Kết quả chạy thử 16/12

Chạy trên cụm `bigd-mn` (kind, 1 control-plane và 2 worker) ngày 16/12/2026, `PROFILE=demo STORAGE=local-path NODE_PIN=on PULL_POLICY=IfNotPresent`,
cụm `bigd` tạm dừng trong lúc thử. Cả quá trình khoảng 30 phút; `MemAvailable` của máy thấp nhất 15,9 GiB (16300 MiB), không chạm ngưỡng 8 GB.

**RAM từng node** (`docker stats`, lúc đang thu thập, sau khoảng 9 phút; làm tròn):

| Node | Vai (nhãn) | `docker stats` | cgroup (gồm page cache) | Ngân sách demo (giới hạn) |
| --- | --- | --- | --- | --- |
| `bigd-mn-control-plane` | storage | 1,83 GiB | 2,4 GiB | 3,5 GiB (gồm cả Spark Operator, thực tế nằm ở worker2) |
| `bigd-mn-worker` | streaming, serving | 2,69 GiB (CPU 109%) | 3,1 GiB | 3,6 GiB (MongoDB, Redis, stream-detect; chưa tính collector và certstream-server) |
| `bigd-mn-worker2` | batch | 0,64 GiB | 0,75 GiB | không có job nào, chỉ các operator |
| Tổng ba node | | 5,2 GiB | | |

Working set từng container (crictl): Kafka broker 613 MiB (heap 512m, limit 1 GiB), MinIO 156, PostgreSQL catalog 63, kube-apiserver 477, etcd 86,
MongoDB 138, driver stream-detect 857 (limit 1152), executor stream-detect 1530 (limit 1536), Strimzi operator 249, topic operator 155.
Máy chủ: `MemAvailable` 16,9 GiB lúc đầu thu thập, 15,9–16,4 GiB suốt phần còn lại, 21,2 GiB sau `mn-down` (khi bigd đang dừng).
Số đo là một lần chạy trong 10 phút, chưa lặp lại.

**Pod nằm ở đâu** (`make mn-status`): đúng nhãn cho các pod được ghim.

| Node | Pod |
| --- | --- |
| `bigd-mn-control-plane` | Kafka broker, kafka-exporter, MinIO, Lakekeeper, PostgreSQL catalog |
| `bigd-mn-worker` | MongoDB, Redis, collector, certstream-server (không ghim, scheduler chọn), driver và executor stream-detect |
| `bigd-mn-worker2` | Strimzi operator, entity operator, Spark Operator webhook (không ghim nên rơi vào node batch) |

Spark Operator controller và các operator chưa ghim; nên ghim chúng vào node `storage` khi cần giữ node batch trống.

**Kết quả:** sau khoảng 10 phút thu thập, MongoDB `scamradar.domains` có 39 tài liệu do speed layer ghi (không mở domain nào). Không đếm riêng topic `alerts.v1`.
`collect-off` đưa collector và certstream-server về 0 replica.

**Lỗi đã gặp**

1. `kind create` lỗi: kubelet của worker thoát với `inotify_init: too many open files` (và `fsnotify watcher init: too many open files`).
   Máy đặt `fs.inotify.max_user_instances = 128`, cụm `bigd` và các container khác đã dùng gần hết nên node thứ hai không còn instance cho cAdvisor.
   Tránh: dừng cụm `bigd` khi thử (đã làm lần này), hoặc nâng `fs.inotify.max_user_instances` lên 512 (cần root, ghi vào `~/bigd/teardown.sh`).
   `mn-up` nay dùng `kind create --retain` để container còn lại và đọc được log kubelet (`docker exec <node> journalctl -u kubelet`).
2. `make build-collector` lỗi `"/ingestion/certstream": not found`: `.dockerignore` loại hết (`*`) và chỉ cho qua file của Spark.
   Sửa: thêm `!ingestion/__init__.py` và `!ingestion/certstream/`.
3. `make mn-deploy` lần đầu dừng ngay ở `deploy-storage` vì `failed to download openapi ... EOF` từ API server, ngay sau `mn-load`; chạy lại thì qua (khoảng 12 phút đến khi stream-detect được nộp). Chưa rõ nguyên nhân.
4. Executor `stream-detect` bị OOMKilled (exit 137) sau khoảng 2,5 phút với 768m + 768m; executor thay thế sống tiếp nhưng working set 1530/1536 MiB, sát trần.
   Sửa trên nhánh này: `PROFILE=demo` giữ heap executor 1g (1g + 768m = 1792 MiB); tổng giới hạn nền tảng + stream-detect thành 7,1 GiB, vẫn dưới 8 GiB. **Chưa chạy lại để kiểm.**
5. Spark Operator controller khởi động lại một lần (`Error`, exit 1, trong lúc nộp job); chưa lấy được log nguyên nhân.

Việc tiếp theo: chạy lại với executor 1g để kiểm không còn OOMKilled, lấy log controller nếu lặp lại, ghi số vào `docs/benchmarks/scaling.md`.

## Kết quả chạy thử lần 2

Chạy lại `bigd-mn` ngày 16/12/2026 (17:58 đến 18:19, khoảng 21 phút), `PROFILE=demo STORAGE=local-path NODE_PIN=on`, cụm `bigd` tạm dừng.
`MemAvailable` thấp nhất 10,0 GiB (10231 MiB lúc `stream-detect`, `stream-bronze`, Airflow và job batch cùng chạy), không chạm ngưỡng 8 GB.
`mn-up`, `mn-load`, `mn-deploy` (khoảng 9 phút) chạy một lần không lỗi. Để batch có dữ liệu đầu vào tôi bật thêm `stream-bronze` bằng `make deploy-stream-bronze` (không có `PROFILE`, nên 2 GiB executor như mặc định).

**(a) Executor `stream-detect` heap 1g vẫn bị OOMKilled.** Với 1g + 768m (limit 1792 MiB), working set của executor: 1689 MiB lúc 18:11, 1748 MiB lúc 18:14;
lúc 18:18:20 (khoảng 10 phút sau khi chạy) executor 1 thoát exit 137 (`SIGKILL, possible container OOM`), Spark Operator tạo executor 2 (working set 1169 MiB lúc 18:19).
Vậy 1792 MiB chưa đủ cho `stream-detect`; mức 2048 MiB mặc định (1g + 1g) là mức đã dùng. Kết luận: **PROFILE=demo không nên giảm overhead executor `stream-detect`**
(chưa thử 1g + 1g trên bigd-mn). Trên nhánh này `PROFILE=demo` đã đặt lại executor `stream-detect` 1g + 1g; nền tảng + `stream-detect` là 7,3 GiB, vẫn dưới 8 GiB. **Chưa chạy lại để kiểm.**

**(b) PREFILTER=1 chạy trên cụm.** Hai query của `stream-detect` (Prometheus servlet của driver, cùng một lần chạy):

| Lúc | inputRate (dòng/s) | processingRate (dòng/s) | latency (s) |
| --- | --- | --- | --- |
| 18:11 | 553 và 624 | 234 và 253 | 94 và 91 |
| 18:14 | 665 và 667 | 342 và 332 | 184 và 184 |

Tốc độ xử lý khoảng 230–340 dòng/s mỗi query, so với 10–30 chứng chỉ/s mỗi core đo ở lần trước (`docs/benchmarks/streaming.md`, không bật PREFILTER) và khoảng 320/s của luồng thật.
Nhưng inputRate lớn hơn processingRate và latency tăng từ 91 lên 184 s, nghĩa là job vẫn không theo kịp (đang xử lý backlog từ khi khởi động, một executor 1 core).
Các số `Rate` ở 18:16 và 18:19 y hệt 18:14, nên gauge có thể không cập nhật khi executor bị kill; cũng không có lần đo tốc độ nào ở lần chạy trước để so sánh trực tiếp.
Số tài liệu trong MongoDB `scamradar.domains` sau khoảng 10 phút thu thập: **207** (lần trước 39 trong cùng khoảng thời gian, không PREFILTER). Hai lần chạy khác nhau về nhiều thứ (backlog, executor), nên đây chỉ là gợi ý, chưa phải so sánh có kiểm soát.

**(c) Airflow và batch.** `make airflow-up PROFILE=demo` chạy được (pod Airflow working set 0,9–1,2 GiB). Bỏ tạm dừng DAG (`airflow dags unpause scamradar_daily`) làm lịch chạy bù một lần
`scheduled__2026-12-16T01:00` ngay, nên lần trigger tay với lát giờ nhỏ (`{"hours":"18.2-18.25","steps":"silver"}`) nằm trong hàng đợi và chưa chạy. Chuỗi chạy bù: bước **silver** thành công sau 1 phút 47 giây
(18:16:13 đến 18:18:00), bước features đang chạy lúc `mn-down`; các bước sau chưa chạy. Silver chạy trên ngày 16/12 gồm khoảng 5 phút dữ liệu bronze; không đếm số dòng.
Pod driver của DAG nằm ở `bigd-mn-control-plane`, không phải node batch, vì DAG chưa đặt nodeSelector (việc của P4: `bigd.role/batch: "true"`). Executor features nằm ở worker (cùng node với `stream-detect`).

**RAM từng node khi `stream-detect`, `stream-bronze`, Airflow và batch cùng chạy** (`docker stats`, 18:19):

| Node | silver chạy (18:18) | features chạy (18:19) |
| --- | --- | --- |
| `bigd-mn-control-plane` | 2,70 GiB | 2,72 GiB |
| `bigd-mn-worker` | 3,28 GiB | 3,82 GiB |
| `bigd-mn-worker2` | 3,99 GiB | 4,00 GiB |
| Tổng | 9,98 GiB | 10,54 GiB |

Trước khi có batch (18:11): 1,78 / 3,27 / 3,49 GiB. Working set lớn nhất đo được: executor `stream-bronze` 1888 MiB, executor `stream-detect` 1748 MiB, executor features 1065 MiB, Airflow 1164 MiB, driver `stream-detect` 846 MiB, driver `stream-bronze` 685 MiB.
`stream-bronze`, Strimzi operator và Spark Operator rơi vào `bigd-mn-worker2` vì không được ghim.

**Việc tiếp theo**
- P1: chạy lại `bigd-mn` với executor `stream-detect` 1g + 1g để kiểm không còn OOMKilled.
- P4: DAG thêm nodeSelector `bigd.role/batch` cho SparkApplication; khi `unpause` trên cụm thử nên đặt `catchup=False` hoặc pause lại trước khi trigger tay.
- P2: `deploy-stream-bronze` chưa nhận `PROFILE`, `PIN_STREAMING` và `PULL_POLICY` (xem phần việc tiếp theo ở trên).
- Chưa kiểm: chuỗi batch đầy đủ, `alerts.v1` đếm riêng, tốc độ PREFILTER sau khi backlog hết.

## Danh sách kiểm tra cho lần chạy thử cuối

Theo `docs/report/demo-script.md` (P5). Chạy khi người vận hành cho phép; mọi lệnh có `KUBECONFIG=~/bigd/kube/config-mn` ngay trước, không đụng cụm `bigd`.

1. [ ] `make mn-up`, build 3 image (`build-spark`, `build-collector`, `make -f serving/Makefile build-serving`), `make mn-load`, `make mn-deploy`; `serving` rollout xong, Secret `serving` có (`kubectl get secret serving -n serving`, không in giá trị).
2. [ ] `make mn-status`: pod đúng node (Kafka, MinIO, Lakekeeper, PostgreSQL ở `storage`; MongoDB, Redis, collector, `stream-detect`, `serving` ở `streaming/serving`; job batch và driver DAG ở `batch`).
3. [ ] `make collect-on`; sau 5 đến 10 phút `stream-detect` vẫn chạy, executor không OOMKilled (`kubectl get events -n spark`), MongoDB `scamradar.alerts` và `domains` tăng.
4. [ ] Dashboard mở được: `KUBECONFIG=~/bigd/kube/config-mn kubectl port-forward -n serving svc/serving 8501:8501`, rồi mở `http://localhost:8501`. Trang **Feed cảnh báo** hiện cảnh báo mới (domain dạng `hxxps://abc[.]com`, không có liên kết; không mở domain nào).
5. [ ] Có điểm batch: `make airflow-up PROFILE=demo NODE_PIN=on`, bật `stream-bronze` (cần dữ liệu bronze), trigger `scamradar_daily` trên lát nhỏ với bước `score` hoặc chạy `batch_ml score` một lần; trang **Gộp điểm speed và batch** có cột batch (không chỉ "Chỉ speed").
6. [ ] `docker stats` từng node và `free -m` khi mọi thứ chạy; `MemAvailable` không dưới 8 GB (dưới thì `make mn-down` ngay).
7. [ ] Độ trễ cảnh báo: sau khi thu thập chạy vài phút, `KUBECONFIG=~/bigd/kube/config-mn make detect-latency DETECT_MINUTES=10` (chỉ đọc `alerts.v1`); ghi p50, p95, max vào `docs/benchmarks/streaming.md`. p50 tăng dần theo giờ nghĩa là job không theo kịp luồng.
8. [ ] `make collect-off`, `make airflow-down`, `make mn-down`; cụm `bigd` không bị đụng.

## Kết quả chạy thử lần cuối

Chạy `bigd-mn` ngày 16/12/2026 (18:45 đến 19:15 UTC, khoảng 30 phút) trên nhánh `p1/mn-final`: `PROFILE=demo` nay có `TRIGGER_SECONDS=30` và executor `stream-detect` 2 core (đề xuất của P3).
Thu thập từ 18:57 đến 19:13, `MemAvailable` thấp nhất 10,7 GiB (10996 MiB), không chạm 8 GB. Đã `mn-down` lúc 19:15:36.
Máy chủ chỉ còn 8 đến 9 GB trống theo đo lúc cuối, nên tôi không bật thêm gì và dừng sớm.

**Pod đúng node:** ghim đúng nhãn cho cả serving, stream-bronze và DAG.

| Node | Pod |
| --- | --- |
| `bigd-mn-control-plane` | Kafka broker, kafka-exporter, MinIO, Lakekeeper, PostgreSQL catalog |
| `bigd-mn-worker` | MongoDB, Redis, collector, certstream-server, **serving**, driver và executor `stream-detect`, driver và executor **stream-bronze** (nay ghim `streaming`) |
| `bigd-mn-worker2` | Airflow, driver và executor của DAG (silver, features), Strimzi operator, entity operator, Spark Operator |

Dashboard: `kubectl port-forward -n serving svc/serving 8501:8501` trả HTTP 200 cho `/` và `/_stcore/health` (chỉ kiểm mã HTTP, không mở trang domain).

**Điểm batch: chưa có.** DAG `scamradar_daily` trên lát nhỏ (`steps=silver,features,gold`) chạy xong các bước đó trên worker2 (node batch), nhưng bước `score` cần mô hình `s3a://models/domain_clf/v1`
mà cụm mới chưa có (cần `label` và `train` trước, cần nhiều ngày dữ liệu). MongoDB lúc 19:15: `alerts` 480, `domains` 480, trong đó không tài liệu nào có trường `batch`.
Vì vậy mục "có điểm batch" của danh sách kiểm tra chưa đạt trên cụm sạch; trình diễn cần mô hình đã huấn luyện (ví dụ nạp từ cụm `bigd`).

**stream-detect có theo kịp không:**

| Cấu hình | Executor | Kết quả |
| --- | --- | --- |
| trigger 10 s, 1 core (lần 2) | 1g + 768m | bị OOMKilled sau khoảng 10 phút |
| trigger 30 s, 2 core | 1g + 1g | OOMKilled 4 lần trong 10 phút (19:00, 19:04, 19:05, 19:06), driver thất bại rồi chạy lại |
| trigger 30 s, 2 core | 1g + 1536m | không lỗi trong 8 phút theo dõi (19:07 đến 19:15), working set lớn nhất 2078 MiB / limit 2560 MiB |

Với 2 core: inputRate 430 đến 760 dòng/s, processingRate 1200 đến 1630 dòng/s mỗi query (cao hơn input), latency 8 đến 10 s theo gauge của Spark. Vậy job **theo kịp** khi executor sống. Latency gauge này không phải độ trễ từ chứng chỉ đến cảnh báo; chưa đo cái sau.
Hai điều chưa kiểm: một lần chạy 8 phút chưa chứng minh hết OOM, và nâng `memoryOverhead` lên 1536m là suy luận (hai worker Python, một mỗi core), chưa thử giá trị khác.
`PROFILE=demo` đã đặt executor 2 core, 1g + 1536m; nền tảng + `stream-detect` là 7,8 GiB, vẫn dưới 8 GiB nhưng sát.

**RAM từng node** (`docker stats`): lúc `stream-detect`, `stream-bronze` và serving chạy (19:02): 2,04 / 5,92 / 1,48 GiB (control-plane / worker / worker2); lúc có thêm batch (19:10): 2,10 / 5,95 / 2,55 GiB;
lúc cuối (19:15): 2,18 / 5,67 / 2,45 GiB (tổng 10,3 GiB). Worker mang nhiều nhất vì ghim `streaming` và `serving` chung. Working set (crictl): executor `stream-detect` 2078 MiB, executor `stream-bronze` 1914 MiB, driver `stream-detect` 980 MiB, Airflow 1171 MiB, executor features 1093 MiB.

**Lỗi và việc còn lại**
1. `mn-load` lỗi `image not present` vì tôi sửa commit (đổi tag git) sau khi build; build lại ảnh sau mỗi lần đổi HEAD.
2. `mn-deploy` lần đầu lỗi `etcdserver: request timed out` khi cài CRD Strimzi ngay sau `mn-up`; chạy lại thì qua (xuất hiện cùng kiểu với lỗi openapi EOF ở các lần trước: API server chưa ổn định ngay sau khi tạo cụm).
3. Trigger DAG khi đang pause thì chạy ở trạng thái `queued`; phải `unpause`.
4. Còn thiếu: điểm batch cần mô hình; chưa đo độ trễ chứng chỉ đến cảnh báo; cần chạy lại với executor 1g + 1536m lâu hơn 8 phút.

## Mô hình cho cụm sạch (điểm batch)

Cụm mới chưa có mô hình ở `s3a://models/domain_clf/v1`, nên bước `score` không chạy và `domains` không có khối `batch`. Hai cách (Makefile riêng của P5: `jobs/batch_ml/Makefile`, chạy từ gốc repo):

**(a) Chính: chép mô hình từ cụm `bigd`.** File tar nằm ngoài repo (không commit).

```bash
make -f jobs/batch_ml/Makefile model-export                       # cụm đang trỏ tới: chỉ GET từ MinIO
KUBECONFIG=$HOME/bigd/kube/config-mn make -f jobs/batch_ml/Makefile model-import
make -f jobs/batch_ml/Makefile demo-score DAY=2026-12-16 NODE_PIN=on   # cần ngày đó đã có silver.domain_features
```

`model-export` ghi `~/bigd/data/models/domain_clf-v1.tar` (đổi bằng `MODEL_TAR=`): đo ngày 16/12/2026 là **16 file, 51.200 byte (50 KiB)**, gồm toàn bộ PipelineModel (Imputer, VectorAssembler, GBT) và `metrics`; không chứa domain nào. `model-import` tạo bucket `models` nếu chưa có rồi ghi lại đúng các khoá `domain_clf/v1/...`, bỏ qua thành viên có `..` hoặc ngoài thư mục đó. Script (`jobs/batch_ml/model_transfer.py`) lấy khoá S3 từ Secret `spark-s3` bằng kubectl, mở và tắt `kubectl port-forward` của chính nó; khoá không vào argv hay log. Mặc định `export` và `import` dùng context hiện tại của KUBECONFIG, hoặc `python -m jobs.batch_ml.model_transfer --context <ctx> ...`. Mô hình được train trên dữ liệu của cụm `bigd` (nhãn luật), nên điểm là điểm của mô hình đó, không phải kết quả train lại trên cụm mới.

**(b) Dự phòng: train ngay trên cụm.** `make -f jobs/batch_ml/Makefile demo-train DAY=<ngày> NODE_PIN=on [REGISTRY=... PULL_POLICY=IfNotPresent]` chạy lần lượt `label` và `train` (SparkApplication `batch-ml-label`, `batch-ml-train`) với `DAY` đã có trong `silver.domain_features` (mặc định hôm qua UTC), đợi từng bước COMPLETED hoặc FAILED (`STEP_TIMEOUT`, mặc định 1500 giây). Giữ driver và executor 1g như `batch-ml.yaml`, **không** hạ xuống 768m của `PROFILE=demo`, vì bước train từng bị `OOMKilled` khi giảm heap. Với một ngày đặc trưng thì chia train/test theo băm domain, và nhãn là nhãn luật; chỉ số không so được với cụm `bigd` (xem `docs/benchmarks/ml.md`). Chưa chạy trên cụm nhiều node.

Kiểm đã làm: `make -n` cho `demo-train` với mặc định và với `NODE_PIN=on REGISTRY=reg.local:5000/ PULL_POLICY=IfNotPresent` (test trong `tests/batch_ml/test_model_transfer.py`); `model-export` chạy thật trên `bigd` (chỉ đọc). `model-import` mới được test với S3 giả, chưa chạy trên cụm đích.

## Cụm thật 3 VM (k3s qua Tailscale)

Bố cục demo (khác bảng 4 VM ở đầu file, là bản được dùng): 3 VM Ubuntu 24.04 trên 2 laptop, k3s nhiều node nối qua Tailscale, máy điều khiển (máy chạy `make`, ssh tới các VM) chạy mọi lệnh.

| VM | Nhãn `bigd.role/*` | Chạy |
| --- | --- | --- |
| VM1 | `storage`, `kafka` | k3s server, MinIO, Lakekeeper, PostgreSQL catalog, kafkaExporter, 1 broker Kafka |
| VM2 | `streaming`, `serving`, `batch`, `kafka` | MongoDB, Redis, collector, Streamlit, driver và executor Spark, 1 broker Kafka |
| VM3 | `batch`, `streaming`, `kafka` | executor Spark (stream-detect, batch), 1 broker Kafka |

VM2 và VM3 cùng mang `streaming` và `batch`, nên executor (`SPARK_EXECUTORS=2`, `STREAM_EXECUTORS=2`, anti-affinity preferred) rải trên hai VM. Mọi lệnh `vm-*` dùng kubeconfig riêng `~/bigd/kube/config-vm`, không bao giờ `~/bigd/kube/config`;
không IP hay host nào nằm trong repo, mọi giá trị truyền từ dòng lệnh: `VM1_SSH`, `VM2_SSH`, `VM3_SSH` (đích ssh, ví dụ alias trong `~/.ssh/config`) và `VM1_IP` (IP Tailscale của VM1).

**Ai làm gì**

| Ai | Việc |
| --- | --- |
| Người chuẩn bị VM (trên laptop) | Tạo 3 VM Ubuntu 24.04 (VirtualBox hoặc Hyper-V, mạng bridged hoặc NAT đều được vì đi qua Tailscale); trong mỗi VM cài Tailscale và `sudo tailscale up`; **share** từng VM cho tài khoản Tailscale của máy điều khiển (Tailscale: Machines, Share); thêm public key ssh của máy điều khiển vào `~/.ssh/authorized_keys` của user trên mỗi VM; cho user đó `sudo` không hỏi mật khẩu (`/etc/sudoers.d`, vì lệnh ssh không có tty); báo lại tên máy Tailscale và IP `100.x` của từng VM |
| Máy điều khiển | Mọi bước còn lại: cài k3s, kubeconfig, nhãn, đẩy image, deploy, kiểm tra |

**Từ VM trống đến dashboard** (trên máy điều khiển, trong clone của repo; phiên bản k3s ghim bằng `K3S_VERSION`, cùng giá trị cho server và agent):

1. **Kiểm đường đi:** `ssh $VM1_SSH hostname` (và VM2, VM3), `ssh $VM1_SSH 'ip -4 addr show tailscale0'` có IP `100.x`; `ssh $VM1_SSH sudo -n true` không hỏi mật khẩu.
2. **k3s server trên VM1:** chép script rồi chạy
   `scp deploy/k3s/*.sh $VM1_SSH:/tmp/ && ssh $VM1_SSH "/tmp/install-server.sh --node-ip $VM1_IP --version $K3S_VERSION"`.
   Script dùng IP và `tailscale0` cho node, API và flannel, tắt `traefik` và `servicelb` cho đỡ RAM, giữ `local-storage` (StorageClass `local-path`). `--dry-run` chỉ in lệnh.
3. **Token và join VM2, VM3:** lấy token một lần rồi đẩy qua ssh vào file tạm 0600 trên mỗi agent (không để token trong tham số lệnh):
   `ssh $VM1_SSH 'sudo cat /var/lib/rancher/k3s/server/node-token' | ssh $VM2_SSH 'umask 077; cat > /tmp/k3s-token'` (tương tự VM3), sau đó trên mỗi agent
   `/tmp/install-agent.sh --url https://$VM1_IP:6443 --node-ip <ip-tailscale-của-vm> --version $K3S_VERSION --token-file /tmp/k3s-token`, rồi xoá `/tmp/k3s-token`.
4. **Kubeconfig:** `make vm-kubeconfig VM1_SSH=... VM1_IP=...` ghi `~/bigd/kube/config-vm` (quyền 600) với địa chỉ API là IP Tailscale của VM1; in danh sách node, cả 3 phải `Ready`.
5. **Nhãn:** `make vm-label VM1_SSH=... VM2_SSH=... VM3_SSH=...` (tên node là hostname của VM); in bảng nhãn theo bố cục trên.
6. **Image:** trên máy điều khiển `make build-spark build-collector` và `make -f serving/Makefile build-serving`, rồi `make vm-load VM2_SSH=... VM3_SSH=...`.
7. **Mô hình:** cần file tar (không commit): `make -f jobs/batch_ml/Makefile model-export` (trên cụm `bigd` còn chạy, chỉ đọc) hoặc chép sẵn tới `~/bigd/data/models/domain_clf-v1.tar`. `vm-deploy` kiểm file này trước khi chạy.
8. **Deploy:** `make vm-deploy` (cần `.env` cho `make secrets`): `deploy-core`, Spark Operator, `stream-detect`, certstream-server, collector, serving (Secret `serving` đọc từ `mongodb-app`) và `model-import`, với
   `PROFILE=demo STORAGE=local-path KAFKA_REPLICAS=3 NODE_PIN=on PULL_POLICY=IfNotPresent SPARK_EXECUTORS=2 STREAM_EXECUTORS=2`. `make vm-status` xem node và pod (cột NODE).
9. **Dashboard:** `KUBECONFIG=~/bigd/kube/config-vm kubectl port-forward -n serving svc/serving 8501:8501`, mở `http://localhost:8501` (chỉ xem trang của ta; không mở domain nào hiện trên màn hình).
10. **Thu thập:** `KUBECONFIG=~/bigd/kube/config-vm make collect-on`; tắt bằng `collect-off`. Gỡ cụm: `/usr/local/bin/k3s-agent-uninstall.sh` trên VM2, VM3 rồi `/usr/local/bin/k3s-uninstall.sh` trên VM1.

**Vì sao đẩy image trực tiếp, không registry hay Spegel.** `vm-load` chạy `docker save | gzip | ssh <vm> 'gunzip | sudo k3s ctr -n k8s.io images import -'` (script `deploy/k3s/import-image.sh`, bỏ qua nếu VM đã có image).
Cách này không cần dựng gì thêm: không registry trong cụm, không cấu hình `registries.yaml` hay mirror nhúng (Spegel) của k3s, và `PULL_POLICY=IfNotPresent` tìm thấy image trong containerd như ở kind. Image Spark (khoảng 3 GB) chỉ cần ở VM2 và VM3
(chỉ hai nơi chạy driver và executor; VM1 không chạy job), collector và serving chỉ ở VM2 (nhãn `serving`), nên đẩy hai lần chứ không ba. Đổi lại, ảnh đi qua Internet từ máy điều khiển tới từng laptop: nén gzip và bỏ qua khi đã có giảm bớt, nhưng lần đầu vẫn lâu.
Phương án chép một lần vào VM1 rồi để các node lấy của nhau (Spegel) bớt một lần truyền nhưng thêm cấu hình mirror và phụ thuộc vào cách k3s phân phối image; chưa chọn vì mong cách đơn giản và chắc hơn. Chưa thử trên VM thật.

**RAM** (giới hạn khai trong manifest, ước lượng chưa đo): `vm-deploy` dựng 3 broker (3 GiB), Spark Operator (0,75 GiB), `stream-detect` 5760 MiB (5,6 GiB: driver 1152 MiB và 2 executor, mỗi executor 1 core, 1g + 1280m = 2304 MiB, cấu hình của `STREAM_EXECUTORS>1`), MongoDB, Redis, MinIO, Lakekeeper, PostgreSQL: khoảng **11,8 GiB** cho nền tảng và `stream-detect`,
chưa gồm collector, certstream-server, serving, Airflow, batch, hệ điều hành và k3s. Ước lượng theo VM: VM1 khoảng 2,7 GiB; VM2 khoảng 5,3 GiB (broker, MongoDB, Redis, driver, một executor); VM3 khoảng 3,3 GiB khi chỉ có broker và một executor, thêm 3 đến 4 GiB khi chạy job batch.
Vì vậy nên cấp VM2 và VM3 mỗi VM từ 8 GB, VM1 từ 4 GB; với laptop ít RAM hơn, giảm `STREAM_EXECUTORS` hoặc `KAFKA_REPLICAS`.

**Checklist ngày demo**

1. [ ] Cả 3 VM bật, Tailscale lên, `make vm-status`: 3 node `Ready`, pod broker Kafka ở 3 node khác nhau, `bigd-kafka-broker-*` đủ 3.
2. [ ] `stream-detect` `RUNNING`, hai executor ở hai VM khác nhau (`kubectl get pods -n spark -o wide`), `collect-on` đã chạy, MongoDB `scamradar.alerts` tăng.
3. [ ] ISR của `ct.raw` đủ 3 (lệnh ở mục Kafka phân tán); `serving` sẵn sàng, port-forward `8501` trả HTTP 200.
4. [ ] Trang **Feed cảnh báo** có cảnh báo mới; **Gộp điểm speed và batch** có cột batch (nhờ `model-import` và một lần `batch_ml score`, xem mục mô hình cho cụm sạch).
5. [ ] Chuẩn bị trước: image đã `vm-load` (không đẩy image giữa buổi demo), `docs/report/demo-script.md` mở sẵn, biết ai tắt VM3.
6. [ ] Sau demo: `collect-off`, kiểm không còn Pending, ghi lại RAM mỗi VM (`free -m`) nếu cần cho báo cáo.

**Kịch bản tắt VM3 trên cụm này.** Làm theo mục "Kịch bản demo chịu lỗi" ở phần Kafka phân tán (ISR của `ct.raw` từ 3 xuống 2, collector vẫn ghi, bật lại thì về 3). Riêng ở bố cục này, VM3 còn một executor `stream-detect`: Spark xin executor thay thế và nó lên VM2 khi còn RAM (affinity chỉ là ưu tiên), nên job chậm đi chứ không dừng.
Với `NODE_PIN=on`, driver của `stream-detect` và `stream-bronze` được ghim thêm bằng `driver.nodeSelector` `bigd.role/streaming` và `bigd.role/serving` (`PIN_STREAM` trong `Makefile`; `executor.nodeSelector` là `streaming`); chỉ VM2 mang `serving`, nên driver luôn ở VM2 và tắt VM3 không làm đứt ứng dụng. Executor giữ như cũ.
Hệ quả: tắt VM2 thì driver không có chỗ chạy (Pending) cho tới khi VM2 về, nên kịch bản tắt máy chỉ dùng cho VM3. Chưa thử trên VM thật.
Mất cả laptop chứa VM1 và VM3 vẫn mất 2/3 broker như đã ghi ở phần giới hạn.

## Bản rút gọn (`PROFILE=lite`, `VM_PROFILE=lite`) cho VM 4 và 5 GB

Cụm thật có VM lưu trữ 5 GB và 4 CPU, VM batch 5 GB và 4 CPU, VM streaming + serving **4 GB và 4 CPU** (chật nhất về RAM; lúc đo chiều 19/12/2026 VM này chỉ có 2 CPU, tối 19/12 được nâng lên 4 CPU sau khi tắt Hyper-V trên laptop của nó); mỗi VM có swap 4 GB. Sau hệ điều hành và k3s, một VM 4 GB còn khoảng 2,8 GB cho pod.
`PROFILE=lite` chồng lên `demo` (mọi chỗ của demo vẫn áp, thêm cấu hình bên dưới); `default` và `demo` ra lệnh y như cũ (test so `make -n`). `make vm-deploy VM_PROFILE=lite` dùng `PROFILE=lite STORAGE=local-path KAFKA_REPLICAS=3 NODE_PIN=on PULL_POLICY=IfNotPresent SPARK_EXECUTORS=1 STREAM_EXECUTORS=3` (`VM_LITE_STREAM_EXECUTORS`)
và không cài Airflow hay Grafana (không nằm trong `vm-deploy`). Mặc định `VM_PROFILE=full` giữ bản đầy đủ ở trên.

**Bố cục** (`make vm-label VM_PROFILE=lite`; nhãn `batch` trên VM2 của bản đầy đủ được gỡ):

| VM | Nhãn `bigd.role/*` | Chạy |
| --- | --- | --- |
| VM1 (5 GB, 4 CPU) | `storage`, `kafka` | k3s server, 1 broker, kafkaExporter, topic operator, Strimzi operator, MinIO, Lakekeeper, PostgreSQL, Spark Operator, certstream-server |
| VM2 (4,9 GB, 4 CPU; 2 CPU tới tối 19/12) | `streaming`, `serving`, `stream-exec`, `kafka` | 1 broker, MongoDB, Redis, collector, serving, **driver** và **1 executor** `stream-detect` |
| VM3 (5 GB, 4 CPU) | `batch`, `streaming`, `stream-exec`, `kafka` | 1 broker, **2 executor** `stream-detect` (1 core mỗi cái), driver và executor job batch |

Thay đổi so với `demo`, mỗi thay đổi nằm ở một chỗ trong `Makefile` hoặc `deploy/profile/lite/`:

| Phần | `lite` | Cách áp |
| --- | --- | --- |
| Kafka broker | 3 broker, heap 256m, memory request = limit 768Mi, cpu request 200m (limit 1); topic operator cpu request 50m | `KAFKA_LITE_SED` |
| Spark driver (mọi job) | heap 512m, overhead giữ nguyên, `coreRequest` 250m | `LITE_SPARK_SED` |
| Spark executor | `coreRequest` 500m; batch heap 512m (overhead giữ nguyên); **stream-detect giữ 2 core, 1g + 1536m** (từng OOMKilled ở mức thấp hơn) | `LITE_SPARK_SED`, `EXEC_BATCH_LITE` |
| Executor `stream-detect` | `executor.nodeSelector` `streaming` và `stream-exec`; `driver.nodeSelector` `streaming` và `serving` | `PIN_STREAM` (`stream-exec` chỉ khi `PROFILE=lite`; cần `NODE_PIN=on`) |
| MinIO, MongoDB, Redis, Lakekeeper, PostgreSQL | chỉ hạ CPU request (100m, 100m, 50m, 50m, 50m); memory như demo | `deploy/profile/lite/*.yaml` |
| Spark Operator, Strimzi operator | lên VM lưu trữ (`nodeSelector`), CPU request 50m; limit bộ nhớ giữ | `deploy/profile/lite/spark-operator.yaml`, `strimzi-operator.yaml` |
| certstream-server | ưu tiên VM lưu trữ (`nodeAffinity` preferred) để VM serving đỡ tải | `CERTSTREAM_LITE_SED` |

`stream-detect` không đặt `spec.nodeSelector`; VM3 mang cả `streaming` và `stream-exec` nên executor lên VM3, driver (cần `streaming` và `serving`) chỉ lên VM2. `SPARK_EXECUTORS` giữ 1.

**Tổng request và limit theo VM** (tính từ manifest và values sau khi chồng profile; `tests/deploy/test_lite.py` tính lại và kiểm trần). CPU tính bằng mCPU, bộ nhớ bằng MiB; pod Spark: request = limit = heap + overhead.

| VM | CPU request | CPU limit | RAM request | RAM limit | Pod |
| --- | --- | --- | --- | --- | --- |
| VM1 (4 CPU, 5 GB) | 900 | 8200 | 2752 | 4352 | broker 200/768, exporter 50/64, topic operator 50/256, Strimzi 50/384, MinIO 100/384, Lakekeeper 50/128, PostgreSQL 50/128, Spark Operator 50/256 + 50/128, certstream-server 250/256 |
| VM2 (4 CPU, 4,9 GB) | 1250 | 6000 | 4480 | 5312 | broker 200/768, MongoDB 100/384 (limit 768), Redis 50/128, collector 100/128, serving 50/128, driver `stream-detect` 250/896, 1 executor `stream-detect` 500/2048 |
| VM3 (4 CPU, 5 GB) | 1200 | 3000 | 4864 | 4864 | broker 200/768, 2 executor `stream-detect` 500/2048 mỗi cái |

Request CPU ở VM2 là 750m trên 2000m, còn chỗ cho k3s agent và cao điểm; limit CPU cao hơn nhiều chỉ là trần cho phép bùng nổ, không đặt trước. Kubernetes xếp pod theo request, nên cả ba VM đều xếp được (RAM allocatable khoảng RAM VM trừ 0,3 GiB).
Khi chạy batch trên VM3: driver 512m + 384m (job `smoke` dùng overhead 256m) và executor 512m + 1g (overhead job feature) cộng thêm khoảng 2,4 GiB request, nên VM3 lên tới 5,7 GiB request nếu `stream-detect` vẫn chạy, vượt allocatable 4,6 GiB; xem phần tạm dừng bên dưới.

**RAM thực ước lượng** (chưa đo; dựa số đo `bigd-mn` ở trên: control-plane 2,18, worker 5,67, worker2 2,45 GiB cho cả node kind, và working set từng container: broker 613 MiB ở heap 512m, MinIO 156, PostgreSQL 63, MongoDB 138, Strimzi operator 249, topic operator 155, driver `stream-detect` 857 đến 980, executor `stream-detect` 2078 ở 2 core):

| VM | Pod (working set ước lượng) | Cộng hệ điều hành và k3s | RAM VM |
| --- | --- | --- | --- |
| VM1 | khoảng 1,5 GiB (broker 450 vì heap 256m, topic operator 155, Strimzi 249, MinIO 156, PostgreSQL 63, Lakekeeper, Spark Operator, certstream-server và exporter khoảng 450 gộp, chưa đo) | khoảng 1,0 GiB (k3s server gồm apiserver 477 và etcd 86 theo số đo) | khoảng 2,5 GiB trên 5 GB |
| VM2 | khoảng 1,5 GiB (broker 450, MongoDB 138, Redis, collector, serving khoảng 170 gộp, chưa đo; driver 700 vì heap 512m thay 768m, suy luận) | khoảng 0,5 GiB | khoảng 2,0 GiB trên 4 GB |
| VM3 | khoảng 2,5 GiB (broker 450, executor 2078) | khoảng 0,5 GiB | khoảng 3,0 GiB trên 5 GB |

**Chạy batch trên bản rút gọn: tạm dừng `stream-detect` khi thiếu RAM.** Trong lúc `stream-detect` chạy, VM3 đã dùng khoảng 3 GiB; thêm job batch (khoảng 1,9 GiB working set theo số đo executor features 1065 đến 1093 MiB cộng driver) đẩy VM3 qua khoảng 4,9 GiB, quá RAM và phải dùng swap, nên:

```bash
make vm-stream-pause                      # xoá SparkApplication stream-detect (checkpoint ở MinIO giữ nguyên); collector vẫn ghi ct.raw, Kafka giữ 48 giờ
# chạy job batch ở VM3, ví dụ job thử:
KUBECONFIG=~/bigd/kube/config-vm make smoke-spark PROFILE=lite NODE_PIN=on PULL_POLICY=IfNotPresent
make vm-stream-resume VM_PROFILE=lite     # nộp lại stream-detect; đọc tiếp từ checkpoint
```

`vm-stream-resume` chạy `deploy-stream-detect` với đúng biến lite. Bản rút gọn không có Airflow nên DAG `scamradar_daily` không chạy; các bước batch khác chạy bằng Makefile của P4 và P5 với `PROFILE=lite NODE_PIN=on SPARK_EXECUTORS=1`
(mọi target dùng `$(SED_IMAGE)` tự nhận cấu hình lite; root `Makefile` chỉ có `smoke-spark`). Trong lúc dừng, cảnh báo không được tính mới; khi bật lại, Spark xử lý phần Kafka tồn đọng nên có một đoạn bù.

**Rủi ro** (chưa thử trên VM thật):
1. Broker heap 256m với memory 768Mi chưa đo; KRaft gộp controller và broker có thể OOMKilled hoặc chậm khi bù. Dấu hiệu: pod broker `OOMKilled`, ISR của `ct.raw` tụt. Cách gỡ: nâng `-Xmx` 384m và memory 1Gi trong `KAFKA_LITE_SED` (VM1 và VM3 còn chỗ, VM2 chật).
2. Driver `stream-detect` heap 512m là suy luận từ working set 857 đến 980 MiB ở heap 768m; nếu OOMKilled, đưa về 768m (bỏ dòng heap trong `LITE_SPARK_SED`).
3. Executor 1g + 1536m giữ nguyên nên VM3 sát giới hạn khi batch chạy cùng; `vm-stream-pause` là biện pháp chính, swap chỉ là đệm (chậm).
4. VM2 có 2 CPU tới tối 19/12 (nay 4 CPU): `stream-detect` driver, MongoDB, Redis, collector và serving cùng chạy; CPU request chỉ 750m nhưng cao điểm có thể tranh CPU với k3s agent. Dấu hiệu: batch trigger 30 giây trễ, `kubectl top node` gần 200%.
5. Driver ghim cố định VM2 (nhãn `serving`), executor ghim VM3 (nhãn `stream-exec`): mất VM2 thì `stream-detect` Pending, mất VM3 thì executor Pending; không có node thay thế. Kịch bản tắt VM3 của bản đầy đủ không áp dụng; tắt VM3 ở bản này làm dừng `stream-detect` cho tới khi VM3 về.
6. Kafka 3 broker trên 3 VM vẫn cần cả 3 VM để giữ `min.insync.replicas` 2; mất một VM thì còn ISR 2 như ở bản đầy đủ, mất hai VM thì ngừng ghi.
7. Nhãn `stream-exec` là nhãn mới: sau `vm-label VM_PROFILE=lite` phải thấy cột `bigd.role/stream-exec` chỉ ở VM3 (`make vm-status VM_PROFILE=lite`), nếu không executor Pending.

## Sự cố khi dựng thật

Gặp khi dựng cụm 3 VM bằng k3s (`VM_PROFILE=lite`); mô tả chung, không gắn với máy hay người cụ thể.

| Triệu chứng | Nguyên nhân | Cách xử lý |
| --- | --- | --- |
| Kafka kẹt `NotReady`, VM kéo image rất chậm (khoảng 0,3 MB/s qua Wi-Fi) | Image hệ thống (Strimzi, Kafka, MinIO, PostgreSQL, Lakekeeper, Spark Operator, MongoDB, Redis...) không nằm trong `vm-load`; Strimzi 1.3.0 còn chạy kafka-exporter bằng image `kafka-4.3.1` khác broker `4.2.2` | `make vm-load VM_LOAD_SYSTEM=on ...`: máy điều khiển `docker pull --platform linux/amd64`, rồi `docker save \| gzip \| ssh ... k3s ctr images import`, đúng VM theo vai; danh sách lấy từ `deploy/services.yaml` (`deploy/k3s/system-images.py`), bỏ qua image đã có. `spec.kafkaExporter.image` nay đặt bằng image broker nên bớt một image |
| Broker `Init:...` ở node không có image operator | Init container rack awareness của Strimzi dùng image operator trên **mọi** node Kafka | Image operator được đẩy vào cả 3 VM (`VM_LOAD_SYSTEM=on`); entity operator dùng cùng image operator |
| Kubelet kẹt `Pulling` dù image đã import | Kubelet giữ trạng thái kéo cũ | `sudo systemctl restart k3s-agent` trên VM đó (`k3s` trên server) |
| IP LAN của VM đổi sau DHCP | Không ảnh hưởng: `--node-ip` và flannel dùng IP Tailscale | Không cần làm gì; chỉ dùng IP Tailscale trong lệnh |
| VM khựng khoảng 60 giây mỗi 3 đến 4 phút, `dmesg` có `soft lockup` | VirtualBox chạy trên Hyper-V (`VBox.log` có `NEM ... Snail execution mode`) | Giảm số vCPU chỉ bớt, chưa hết. Tắt Hyper-V trên máy chủ (tối 19/12) thì hết: `soft lockup` về 0, sau đó nâng VM lên 4 CPU |
| Sau khi node khởi động lại, `stream-detect` chạy lại nhưng executor mới `Pending` | Executor cũ (owner là SparkApplication nên không bị GC) vẫn chiếm node `stream-exec` duy nhất | `make vm-stream-clean`: với `stream-detect` và `stream-bronze` đang chạy, xoá executor có `spark-app-selector` khác driver hiện tại và in ra đã xoá gì (`deploy/k3s/stream-clean.sh`); `vm-deploy` gọi nó ở cuối, `vm-status` chỉ báo bằng `--dry-run`. Cụm khác: `make vm-stream-clean VM_KUBECONFIG=<kubeconfig>` |
| Webhook Spark Operator từ chối `stream-detect`: "node selector cannot be defined at both SparkApplication and Driver/Executor" | Vừa đặt `spec.nodeSelector` vừa `driver`/`executor.nodeSelector` | Đã sửa ở #81: stream ghim hết xuống driver và executor |
| MongoDB `OOMKilled` ở limit 512Mi dù mongod chỉ khoảng 264Mi | Mỗi readiness/liveness probe sinh một `mongosh` (Node, khoảng 150 MB); node khựng thì probe dồn lại | Đã sửa ở #82: limit 768Mi |

Dashboard: `vm-deploy` đổi Service `serving` thành NodePort `30851` (biến `SERVING_NODEPORT`, mặc định của kind vẫn ClusterIP), mở được bằng IP Tailscale của VM2 với cổng đó.
`vm-load-system` cần `VM1_SSH`, `VM2_SSH`, `VM3_SSH`. Image `kubectl` trong danh sách là của CronJob thu thập (`collect-schedule`), không có image curl riêng.

### `stream-detect` 3 executor trong bản rút gọn, topic `ct.scored`

Đo ngày 19/12 trên cụm lite: `ct.raw` vào 602/s (trước khoảng 320/s), executor 2 lõi chạy kịch trần, độ trễ cảnh báo p50 khoảng 9,5 phút. VM serving (VM2) chỉ dùng khoảng 0,3 lõi và 2,3 trên 4,9 GB, VM batch (VM3) 3,3 trên 4,9 GB.
`vm-label VM_PROFILE=lite` gắn thêm `stream-exec` cho VM2; `vm-deploy VM_PROFILE=lite` đặt `STREAM_EXECUTORS=3` (`VM_LITE_STREAM_EXECUTORS`): 3 executor x 1 core (tổng 3 lõi thay vì 2), anti-affinity preferred rải VM2 và VM3, dự kiến 1 ở VM2 và 2 ở VM3.
Mỗi executor nhiều-executor của lite là **heap 768m + overhead 1280m = 2048 MiB** (`LITE_DETECT_MULTI_SED`; demo và default giữ 1g + 1280m). Giảm heap 1g xuống 768m vì 2 executor 1g + 1280m (2304 MiB) cùng broker là 5376 MiB request, vượt VM3 (khoảng 4,9 GB); với 2048 MiB thì VM3 là 4864 MiB, VM2 là 4480 MiB request (bảng trên).
**Chưa đo**: working set 1 core là khoảng 1750 MiB ở heap 1g, nên limit 2048 chỉ chừa khoảng 300 MiB; VM3 chạy sát 100% RAM, dùng swap khi có batch (dừng `stream-detect` như ở trên). Dấu hiệu sai: executor `OOMKilled`; cách gỡ: đặt `VM_LITE_STREAM_EXECUTORS=2` (một ở mỗi VM, hết áp lực VM3).
Chuyển sang chấm điểm một lần (P3): query score đọc `ct.raw` rồi ghi tên đạt ngưỡng ra topic `ct.scored` (6 partition, `replicas` theo `KAFKA_REPLICAS`, nén zstd, giữ 24 giờ, trong `ingestion/kafka/topics.yaml`, `make deploy-topics` chờ `Ready`); alerts và counts đọc `ct.scored`.

## MinIO distributed (cụm VM)

Lý do: MinIO standalone là một pod, một ổ, ở VM lưu trữ; mất VM đó là mất warehouse (Iceberg), checkpoint streaming và mô hình. Chế độ distributed chia dữ liệu ra các VM bằng erasure coding.
**Trạng thái: có cấu hình và test, chưa chạy trên cụm nào** (chưa `helm install`, chưa đo RAM, chưa thử mất một VM). `helm template` với bộ cờ này chỉ để kiểm cấu hình hợp lệ.

**Bật.** `MINIO_MODE=distributed` (mặc định `standalone`, kind và `default`/`demo` ra lệnh y như cũ), `MINIO_REPLICAS` (mặc định 3, cho phép 2). Cần `STORAGE=local-path`. `make vm-deploy VM_PROFILE=lite` tự dùng distributed (đổi bằng `VM_MINIO_MODE=standalone`); `VM_PROFILE=full` vẫn standalone.
Chart `minio` 5.4.0: `mode: distributed`, `drivesPerNode: 2` (2 pod = 4 ổ, 3 pod = 6 ổ; erasure coding cần tối thiểu 4 ổ), mỗi ổ 20 GiB PVC `local-path` (`deploy/minio/distributed.yaml`). Với `NODE_PIN=on`, pod chạy trên node mang nhãn `bigd.role/minio=true`, mỗi pod một node nhờ `podAntiAffinity` bắt buộc theo hostname (`deploy/pin/minio-distributed.yaml`).
`make vm-label VM_PROFILE=lite` gắn nhãn `bigd.role/minio` cho cả 3 VM; chỉ gắn 2 VM (ví dụ cùng một site) bằng `VM_MINIO_VMS="2 3"`: số pod tự bằng số VM đó, VM còn lại bị gỡ nhãn. Service vẫn tên `minio` (cổng 9000) nên Lakekeeper và Spark không đổi cấu hình.

**Resources.** Chart distributed mặc định request 16 GiB, nên đặt lại: request 100m CPU và 256 MiB, limit 1 CPU và 512 MiB. Nguồn: working set MinIO đo 156 MiB ở standalone (mục "Kết quả chạy thử 16/12"), limit 512 MiB là của `PROFILE=demo`. Chưa đo ở chế độ distributed, nơi mỗi pod giữ thêm metadata và quản lý 2 ổ.

**Ngân sách RAM và đánh đổi.** Trước đây VM batch request 4864/4900 MiB (broker 768 và hai executor `stream-detect` 2048 mỗi cái), không còn chỗ cho thêm pod. Thêm MinIO 256 MiB thì thành 5120 MiB, vượt. Cách chọn: `VM_LITE_STREAM_EXECUTORS` mặc định **2** khi MinIO distributed (một executor mỗi VM, anti-affinity preferred; vẫn 3 khi `VM_MINIO_MODE=standalone`). Đánh đổi: 2 lõi cho `stream-detect` thay vì 3, nên throughput của speed layer thấp hơn mức 3 executor. `ct.scored` (chấm điểm một lần) đã bỏ phần đọc và chấm lại, nhưng **chưa đo** xem 2 executor có đủ cho khoảng 600 bản ghi/giây; nếu không đủ, tăng `VM_LITE_STREAM_EXECUTORS=3` và chấp nhận VM batch sát trần hoặc dùng `VM_MINIO_VMS="1 2"` (MinIO ngoài VM batch, 2 pod).

| VM | CPU request | RAM request | Thay đổi |
| --- | --- | --- | --- |
| lưu trữ | 900 | 2624 | MinIO 384 → 256 MiB |
| serving | 1350 | 4736 | thêm MinIO (4480 → 4736) |
| batch | 800 | 3072 | thêm MinIO, bớt một executor (4864 → 3072) |

(Số CPU và RAM của VM batch ở đây là request tính từ manifest; `tests/deploy/test_lite.py` tính lại và kiểm trần 4900 MiB, CPU serving ≤ 1400m.) Hệ quả phụ: VM batch còn chỗ cho job smoke cạnh `stream-detect` mà không cần `vm-stream-pause`; job batch lớn (executor features, ML) chưa tính, vẫn dùng `vm-stream-pause` nếu thiếu RAM.

**Chuyển từ standalone sang distributed.** Phải dựng lại MinIO vì hai chế độ không chung ổ. Dữ liệu cần giữ: bucket `warehouse`, `checkpoints`, `models`.
1. Dừng ghi: `make collect-off` (hoặc scale collector về 0), xoá `SparkApplication` `stream-detect` và `stream-bronze` (`make vm-stream-pause` cho `stream-detect`) để không còn gì ghi vào MinIO.
2. Sao ra ngoài cụm bằng `mc` trên máy điều khiển, qua `kubectl port-forward -n minio svc/minio 9000`: `mc alias set old http://127.0.0.1:9000 <user> <password>` rồi `mc mirror old/warehouse ./dump/warehouse` (tương tự `checkpoints`, `models`). Không commit thư mục `dump`.
3. Gỡ MinIO cũ và PVC của nó (`helm uninstall minio -n minio`, xoá PVC), gắn nhãn (`make vm-label VM_PROFILE=lite`), cài lại (`make vm-deploy VM_PROFILE=lite` hoặc `deploy-minio` với bộ biến `vm-deploy` truyền vào), chờ đủ pod `minio-0..N-1` Ready.
4. Sao ngược: `mc mirror ./dump/warehouse new/warehouse` (cùng `checkpoints`). Tên bucket giữ nguyên nên đường dẫn `s3://warehouse/...` trong metadata Iceberg và catalog Lakekeeper vẫn đúng; không cần đăng ký lại bảng.
5. Mô hình: hoặc mirror bucket `models`, hoặc `make model-import MODEL_TAR=<tar>` (`vm-deploy` đã làm bước này).
6. Chạy lại `stream-bronze` và `stream-detect`.
**Checkpoint:** giữ `warehouse` và `checkpoints` của `stream-bronze` cùng nhau (cùng thời điểm, sau khi đã dừng job): checkpoint ghi offset Kafka đã xử lý tương ứng với những gì có trong bảng. Mất một trong hai thì không nhất quán: xoá cả hai và dựng lại bronze từ `ct.raw` (còn tối đa 48 giờ) thay vì giữ nửa chừng. Với `stream-detect`, checkpoint có thể xoá (cảnh báo chỉ là dẫn xuất; job đọc lại từ offset sớm nhất còn trong Kafka). Chưa thử các bước này trên cụm.
Cách thay thế, nếu không cần dữ liệu cũ: bỏ qua bước 2 và 4, dựng MinIO mới rồi chạy lại collector và các job.

**Chỉ bật đủ 3 VM khi cùng LAN.** MinIO distributed ghi đồng bộ: một lần ghi chỉ xong khi đủ số ổ (quorum) xác nhận, nên chậm theo VM chậm nhất. Cụm hiện đang 2 site nối qua relay chậm (khoảng 25 KiB/s, ping 1 đến 2 giây): ghi qua đó sẽ nghẽn cả checkpoint của Spark. Ở bố cục 2 site, đặt `VM_MINIO_VMS` là các VM cùng site (2 pod, 4 ổ) và để VM xa ngoài MinIO; chỉ khi cả 3 VM cùng một LAN mới dùng mặc định 3 pod. Lưu ý: 2 pod chịu được mất 1 ổ nhưng với 4 ổ, mất một VM (2 ổ) làm mất khả năng ghi.
Hạn chế khác: `make bronze-size` (`du` qua `deploy/minio`) chỉ đúng với standalone; distributed là StatefulSet nên dùng `kubectl exec -n minio minio-0 -- du -sk /export-0` (dung lượng một ổ, chưa gồm erasure coding).

## MongoDB replica set (`MONGO_MODE=replicaset`)

Mặc định MongoDB là **1 node** (standalone, chart `groundhog2k/mongodb` 0.8.4) và là điểm chết đơn của serving. `MONGO_MODE=replicaset` dựng replica set **PSA**: primary + secondary (2 `mongod` có dữ liệu) + 1 arbiter, mỗi pod một node. Chart 0.8.4 hỗ trợ sẵn (`replicaSet.enabled`, `secondaries`, `arbiter`, `keySecretName`) nên **không viết StatefulSet riêng**: chart tự `rs.initiate`, `rs.add`, `rs.addArb` trong entrypoint và chạy lại được (thành viên đã có thì bỏ qua). Mặc định (`standalone`) và `PROFILE=default|demo|lite` ra lệnh `make -n` y như cũ (test trong `tests/deploy/test_mongo_replicaset.py`).

**Chưa chạy trên cụm nào.** Mọi thứ dưới đây là cấu hình đã kiểm bằng `helm template` (không cài), `make -n` và test với kubectl giả; chưa có số đo bầu cử, độ trễ ghi hay RAM thực.

**Cách bật** (cụm 3 VM, cùng một LAN, xem cảnh báo bên dưới):

```bash
make vm-label VM_PROFILE=lite VM1_SSH=... VM2_SSH=... VM3_SSH=... MONGO_MODE=replicaset   # thêm nhãn bigd.role/mongo=true cho cả 3 VM
make vm-deploy VM_PROFILE=lite VM1_SSH=... VM2_SSH=... VM3_SSH=... VM1_IP=... MONGO_MODE=replicaset
```

`vm-deploy` truyền `MONGO_MODE` cho `make secrets` (tạo thêm Secret `data/mongodb-keyfile`: khoá nội bộ 128 ký tự base64 sinh ngẫu nhiên tại chỗ, không nằm trong `.env` hay repo, không in ra, không ghi đè nếu đã có), `deploy-mongo`, `secrets-stream-detect` và `deploy-serving`. Cụm khác: `make deploy-mongo MONGO_MODE=replicaset STORAGE=local-path NODE_PIN=on` (với `PROFILE` như đang dùng) cùng `make secrets MONGO_MODE=replicaset`. `STORAGE=local-path` là bắt buộc (PVC động theo pod, `make deploy-mongo` dừng nếu thiếu); bản đầy đủ (`VM_PROFILE=full`) cũng chạy được và mang nhãn `mongo` cho cả 3 VM.

| Phần | Giá trị | Nơi |
| --- | --- | --- |
| Values | `deploy/mongodb/replicaset.yaml` (tên `rs0`, 1 secondary, arbiter, keyfile từ Secret, PVC 8Gi `local-path`, arbiter 1Gi) | chồng sau profile và pin |
| Mỗi pod một node | `podAntiAffinity` bắt buộc theo `kubernetes.io/hostname` trên nhãn `app.kubernetes.io/name=mongodb`, cho StatefulSet dữ liệu và arbiter | `replicaset.yaml` |
| Ghim | `NODE_PIN=on`: `nodeSelector` `bigd.role/mongo=true` (thay `deploy/pin/mongodb.yaml` nhãn `serving`); arbiter thêm `bigd.role/serving=true` (VM2), node dữ liệu loại node `serving` | `deploy/pin/mongodb-replicaset.yaml` |
| Probe | `tcpSocket` 27017 cho startup, liveness, readiness (cả arbiter) | `replicaset.yaml` |
| Ghi | URI có `replicaSet=rs0&w=majority&wtimeoutMS=10000`; dashboard thêm `readPreference=primaryPreferred` | `serving/scripts/serving-secret.sh`, `deploy/scripts/stream-detect-secret.sh` |

**Probe vì sao đổi.** Probe mặc định của chart chạy `mongosh` mỗi lần (Node, khoảng 150 MB); đã làm MongoDB `OOMKilled` ở limit 512Mi (#82, xem "Sự cố khi dựng thật"). `tcpSocket` không sinh tiến trình nào nên không tốn RAM. Đánh đổi: chỉ biết cổng mở, không phát hiện `mongod` treo mà vẫn nhận kết nối.

**Vì sao ghi `majority` và giới hạn của PSA.** Có 2 node dữ liệu: `w=majority` cần cả primary lẫn secondary xác nhận, nên khi mất một node dữ liệu, ghi `majority` không hoàn tất cho đến khi node đó về (`wtimeoutMS=10000` để job nhận lỗi thay vì treo; arbiter chỉ bỏ phiếu bầu, không xác nhận ghi). Đọc vẫn chạy trên node còn lại. Arbiter làm chart đặt `defaultWriteConcern` w:1 cho client không khai; hai script đã khai `w=majority` rõ ràng. `mongodb.data.svc` **không còn** ở chế độ này (chart chỉ tạo `mongodb-internal`): URI liệt kê `mongodb-0` và `mongodb-1` qua `mongodb-internal.data.svc.cluster.local:27017`. Secret `mongodb-app-uri` cho `batch_ml score` (tạo tay, xem `jobs/batch_ml/k8s/batch-ml.yaml`) cần cùng dạng URI.

**RAM khi bật cả MinIO distributed (`VM_PROFILE=lite` mặc định) và replica set** (ước lượng theo manifest, chưa đo; `tests/deploy/test_lite.py`, hàm `test_lite_replicaset_psa_fits_each_vm`). Nền của lite với MinIO distributed, 2 executor và MongoDB 1 node là VM1 2624, VM2 4736, VM3 3072 MiB request (mục MinIO distributed). Secondary cùng StatefulSet với primary nên cùng request 384Mi và limit 768Mi; arbiter request 128Mi, limit 256Mi. Với replica set, ghim đặt **arbiter ở VM serving** (VM2, VM tight nhất) và hai node dữ liệu ở VM lưu trữ và VM batch:

| VM | MongoDB 1 node | Replica set (PSA) | Trần |
| --- | --- | --- | --- |
| VM1 (storage) | 2624 | 2624 + secondary 384 = **3008** | 4900 |
| VM2 (serving) | 4736 (có `mongod` 384) | 4736 − 384 + arbiter 128 = **4480** | 4900 |
| VM3 (batch) | 3072 | 3072 + primary hoặc secondary 384 = **3456** | 4900 |

Tất cả ≤ 4900 MiB request nên **không cần bỏ MinIO distributed hay MongoDB replica set để cân**, và bật cả hai cùng lúc được. Lý do chọn: VM2 (4 GB, 4 CPU) chỉ còn 164 MiB nếu giữ `mongod` ở đó; arbiter không giữ dữ liệu nên đặt ở đó là rẻ nhất, hai node dữ liệu sang VM1 và VM3 còn nhiều chỗ (còn 1892 và 1444 MiB). Ghim bằng `deploy/pin/mongodb-replicaset.yaml`: arbiter `bigd.role/mongo` + `bigd.role/serving`; node dữ liệu `bigd.role/mongo` và `nodeAffinity` loại node có nhãn `serving` (nếu không, scheduler có thể đặt node dữ liệu lên VM2 trước, arbiter không còn chỗ). Request CPU: VM1 1000m, VM2 1275m (trần 1300m của test, còn 25m), VM3 900m. Mất VM2 chỉ mất arbiter: còn hai node dữ liệu, vẫn đủ đa số; mất VM1 hoặc VM3 còn node dữ liệu + arbiter, đủ đa số nhưng ghi `majority` cần cả hai node dữ liệu nên bị chặn (xem phần PSA ở trên).
Số liệu CPU và RAM ở đây là request tính từ manifest; khi `stream-detect` và batch cùng chạy hay khi p1 đổi thêm pod, cần tính lại bằng test trên.

**Cảnh báo mạng.** Cụm hiện có 2 site nối qua relay chậm: ghi `majority` đồng bộ qua liên kết chậm làm tăng độ trễ ghi của `stream-detect`, và bầu cử có thể kích hoạt nhầm khi độ trễ vượt thời gian chờ heartbeat. **Chỉ bật đủ 3 node khi cả 3 VM cùng LAN**; nếu hai site, giữ standalone (hoặc đặt primary và secondary cùng site, arbiter khác site, chưa thử).

**Chuyển dữ liệu từ standalone.** Hoặc chấp nhận làm mới (`alerts` tự đầy lại từ speed layer, `domains` do speed và batch ghi lại, mất khối batch cho tới lần `score` kế tiếp), hoặc chép trước khi gỡ: StatefulSet đổi từ PVC tĩnh sang `volumeClaimTemplates` nên **không thể `helm upgrade` tại chỗ**, phải gỡ bản 1 node rồi cài lại.

```bash
# 1. dump (mật khẩu root lấy từ biến môi trường trong pod, không vào argv trên máy điều khiển)
kubectl exec -n data statefulset/mongodb -- sh -c 'mongodump --username "$MONGO_INITDB_ROOT_USERNAME" --password "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --db scamradar --archive' > ~/bigd/data/mongodb-scamradar.archive
# 2. gỡ bản 1 node và cài replica set (PVC cũ giữ nguyên cho tới khi xoá tay)
helm uninstall mongodb -n data
make secrets MONGO_MODE=replicaset && make deploy-mongo MONGO_MODE=replicaset STORAGE=local-path NODE_PIN=on
# 3. restore vào primary (mongodb-0 thường là primary; kiểm bằng rs.hello().isWritablePrimary)
kubectl exec -i -n data mongodb-0 -- sh -c 'mongorestore --username "$MONGO_INITDB_ROOT_USERNAME" --password "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin --archive' < ~/bigd/data/mongodb-scamradar.archive
# 4. Secret serving/serving và spark/stream-detect đã có thì script bỏ qua: xoá hai Secret rồi chạy lại để có URI nhiều host
kubectl delete secret serving -n serving && kubectl delete secret stream-detect -n spark
make secrets-stream-detect MONGO_MODE=replicaset && make -f serving/Makefile deploy-serving MONGO_MODE=replicaset NODE_PIN=on PULL_POLICY=IfNotPresent REGISTRY=
```

Archive nằm ngoài repo (chứa domain thật, không commit). `mongorestore` tạo lại index theo dump; index của `serving` (`serving/app/mongo_indexes.py`) chạy lại được nếu thiếu.

**Chưa làm:** kiểm failover thật (tắt VM chứa primary, đo thời gian bầu và số ghi lỗi), đo độ trễ ghi `w=majority` trên cụm, Service `mongodb` tương thích cho công cụ cũ, `mongodb-app-uri` bằng script.

## Hôm demo: dựng và kiểm trong 15 phút

Điều kiện: 3 VM đã dựng k3s một lần (mục "Cụm thật 3 VM"), image đã nằm trong từng VM (`vm-load` chỉ cần chạy lại khi image đổi), cả 3 VM của hai laptop **cùng một LAN** (trước đó cụm chạy 2 site qua relay chậm, khoảng 25 KiB/s). Các lệnh dưới đây chạy trên máy điều khiển; `VM1_SSH` (VM storage), `VM2_SSH` (VM serving), `VM3_SSH` (VM batch) và `VM1_IP` truyền từ dòng lệnh như mọi target `vm-*` (không ghi vào repo). Lệnh `kubectl` gõ trực tiếp cần `export KUBECONFIG=$HOME/bigd/kube/config-vm`. Mốc thời gian là ước lượng, **chưa chạy thử đủ cả quy trình trên cụm**; chuẩn bị trước một lần.

**1. Bật VM theo thứ tự storage → batch → serving (khoảng 3 phút).** VM storage chứa k3s server nên bật trước, chờ SSH được rồi mới bật VM batch, sau đó VM serving.
```bash
kubectl get nodes                                   # cả 3 node Ready
for v in $VM1_SSH $VM2_SSH $VM3_SSH; do ssh $v 'journalctl -k | grep -c "soft lockup"'; done   # kỳ vọng 0 trên cả 3
ssh $VM1_SSH tailscale ping -c 3 <ip-tailscale-vm-batch>      # phải ra "via <ip>:<cổng>", không phải "via DERP(...)"
ssh $VM1_SSH tailscale ping -c 3 <ip-tailscale-vm-serving>
```
Có `soft lockup`: VM đang khựng (xem "Sự cố khi dựng thật", cần tắt Hyper-V trên máy chủ); đừng demo khi số này tăng. Thấy `via DERP`: đường đi còn qua relay (ping 1 đến 2 giây), chờ khoảng 1 phút rồi ping lại; nếu vẫn DERP thì MinIO distributed và 3 broker sẽ chậm, chuyển sang bố cục một site (`VM_MINIO_VMS` ở bước 3).

**2. Gắn nhãn đủ 3 VM (khoảng 1 phút).**
```bash
make vm-label VM_PROFILE=lite VM1_SSH=... VM2_SSH=... VM3_SSH=...    # VM_MINIO_VMS mặc định "1 2 3"
```
Thêm `MONGO_MODE=replicaset` nếu dùng replica set (nhãn `bigd.role/mongo`). Kiểm cột nhãn của `kubectl get nodes -L ...` in ra cuối lệnh.

**3. MinIO và MongoDB: distributed hay giữ standalone.** Hai chế độ đã có sẵn (mục "MinIO distributed (cụm VM)" và "MongoDB replica set"); `vm-deploy VM_PROFILE=lite` tự dùng MinIO distributed, MongoDB mặc định standalone.
- Cụm còn MinIO standalone cũ và còn thời gian (khoảng 5 phút): làm theo sáu bước chuyển dữ liệu của mục MinIO (mirror, gỡ, dựng lại, mirror ngược), rồi mới `vm-deploy`. Muốn MongoDB replica set thì thêm `MONGO_MODE=replicaset` vào cả `vm-label` và `vm-deploy`; chưa thấy dữ liệu MongoDB nào cần giữ nên dựng mới.
- Không đủ thời gian hoặc cụm sạch: dựng mới luôn (không có dữ liệu cũ để chuyển). Nếu cụm đang chạy dở MinIO standalone mà không muốn chuyển: `make vm-deploy VM_PROFILE=lite VM_MINIO_MODE=standalone` (tự đặt 3 executor `stream-detect`). Đánh đổi: MinIO standalone một pod một ổ ở VM storage, mất VM đó là mất warehouse, checkpoint, mô hình; MongoDB standalone là điểm chết đơn của serving. Demo vẫn chạy, chỉ không chứng minh được chịu lỗi ở tầng lưu trữ.

**4. Dựng và kiểm (khoảng 6 phút).**
```bash
make vm-deploy VM_PROFILE=lite VM1_SSH=... VM2_SSH=... VM3_SSH=... VM1_IP=... MODEL_TAR=<file tar mô hình>
make deploy-topics KUBECONFIG=$HOME/bigd/kube/config-vm        # idempotent; vm-deploy đã gọi, chạy lại nếu topic thiếu
make vm-stream-clean                                           # xoá executor mồ côi; im lặng nếu không có gì
make vm-status VM_PROFILE=lite VM1_SSH=... VM2_SSH=... VM3_SSH=...
```
Kỳ vọng ở `vm-status`: mọi pod `Running` hoặc `Completed` (không `Pending`, `CrashLoopBackOff`, `OOMKilled`), 3 broker `bigd-kafka-broker-*` ở 3 node khác nhau, `minio-0..2` mỗi VM một pod (distributed), `stream-detect-driver` ở VM serving, 2 executor mỗi VM một, `collector` chạy và `certstream-server` ở VM storage; dòng cuối của `vm-status` không in "sẽ xoá ...". Mở dashboard: IP Tailscale của VM serving, cổng `30851`.
```bash
kubectl get sparkapplication -n spark           # chỉ stream-detect: RUNNING (vm-deploy không deploy stream-bronze)
kubectl get pods -n minio -o wide               # distributed: 3 pod Ready ở 3 node
```
`stream-bronze` (ghi `ct.raw` vào Iceberg bronze, đầu vào của batch) chỉ bật khi demo batch, không nằm trong 15 phút này. Bản lite không đủ RAM cho cả `stream-detect`, `stream-bronze` và job batch trên VM batch (xem mục "Bản rút gọn", phần tạm dừng `stream-detect`). Khi cần: `make vm-stream-pause`, rồi `make deploy-stream-bronze PROFILE=lite STORAGE=local-path KAFKA_REPLICAS=3 NODE_PIN=on PULL_POLICY=IfNotPresent STREAM_EXECUTORS=1 KUBECONFIG=$HOME/bigd/kube/config-vm`, chạy job batch, xong thì xoá `stream-bronze` và `make vm-stream-resume`. Bộ biến trên lấy từ `VM_MAKE` của Makefile; chưa chạy thử trên cụm.

**5. Đo nhanh (khoảng 12 phút, chạy song song với phần trình bày).**
```bash
export KUBECONFIG=$HOME/bigd/kube/config-vm
make detect-latency DETECT_MINUTES=10            # chỉ đọc alerts.v1: p50, p95, max độ trễ chứng chỉ -> cảnh báo
off() { kubectl exec -n kafka bigd-kafka-broker-0 -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic ct.raw | awk -F: '{s+=$3} END{print s}'; }
a=$(off); sleep 60; b=$(off); echo "$(( (b-a)/60 )) bản ghi/giây"
```
Mốc so sánh đã đo ngày 19/12 trên 3 VM cùng LAN (trước #84 và #85): `ct.raw` 602,7 bản ghi/giây; độ trễ cảnh báo p50 567 giây, p95 785 giây. Số sau khi chấm một lần (`ct.scored`) và đổi số executor **chưa đo**: ghi lại số mới, không điền số cũ vào chỗ của nó. `detect-latency` chỉ đọc nhưng `kafka-console-consumer` đọc từ đầu nên mất khoảng 20 giây mỗi lần.

**6. Thử chịu lỗi (khoảng 3 phút).** Cách chính: xoá một pod broker.
```bash
kubectl get pods -n kafka -o wide                                   # chọn broker ở VM serving
kubectl delete pod -n kafka <tên-pod-broker>
sleep 30; off                                                       # chạy hàm ở bước 5: ct.raw vẫn tăng
kubectl exec -n kafka bigd-kafka-broker-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic ct.raw     # cột Isr đủ 3 broker thì đã hồi phục
kubectl get sparkapplication -n spark; kubectl get pods -n ingestion -o wide
```
Mốc đo ngày 19/12: collector không khởi động lại, `ct.raw` vẫn tăng, `stream-detect` vẫn `RUNNING`, ISR đủ lại sau 137 giây.
Cách mạnh hơn (chỉ khi còn thời gian; **chưa thử**): tắt hẳn VM batch (`ssh $VM3_SSH sudo poweroff`; không tắt VM serving vì driver `stream-detect` chỉ chạy được ở đó). Kỳ vọng (VM batch có một broker, một pod MinIO và một executor `stream-detect`): node `NotReady`, pod bị đuổi sau khoảng 30 giây nhờ toleration (#94; chưa đo trên cụm) nên `collector` và `certstream-server` chạy lại ở node khác nếu bị ảnh hưởng, ISR còn 2 và `min.insync.replicas=2` vẫn thoả, Spark xin executor thay thế ở VM serving, MinIO distributed mất 2 ổ vẫn đọc và ghi. Với MongoDB replica set, mất một node dữ liệu làm ghi `w=majority` dừng đến khi node về (xem mục MongoDB). Bật lại VM rồi `make vm-stream-clean`.

**7. Tắt êm sau demo (khoảng 2 phút).**
```bash
make collect-off KUBECONFIG=$HOME/bigd/kube/config-vm        # dừng collector và certstream-server
make vm-stream-pause                                         # xoá stream-detect (checkpoint trên MinIO còn)
kubectl delete sparkapplication stream-bronze -n spark --ignore-not-found
ssh $VM2_SSH sudo poweroff    # VM serving trước
ssh $VM3_SSH sudo poweroff    # rồi VM batch
ssh $VM1_SSH sudo poweroff    # VM storage (k3s server, một broker, MinIO) cuối cùng
```
Dữ liệu nằm trên PVC `local-path` của từng VM nên còn nguyên khi bật lại; lần sau bật theo thứ tự ở bước 1 rồi `make vm-stream-resume` và `make collect-on`. `vm-stream-pause` không tắt Kafka hay MinIO.

### Nếu hỏng

| Triệu chứng | Xử lý |
| --- | --- |
| Pod `ErrImagePull` hay `ImagePullBackOff`, hoặc Kafka `Init:` ở node thiếu image | Image không có trên node đó (VM không kéo được ra ngoài). Đẩy từ máy điều khiển: `make vm-load VM2_SSH=... VM3_SSH=...` cho image Spark, collector, serving; `make vm-load-system VM1_SSH=... VM2_SSH=... VM3_SSH=...` cho image hệ thống (qua `docker save | gzip | ssh | k3s ctr import`, bỏ qua image đã có, nên chỉ gửi layer đổi; ép gửi lại bằng `VM_LOAD_FORCE=--force`) |
| Pod kẹt `Pulling` dù image đã có trong node | Kubelet giữ trạng thái cũ: `ssh <vm> sudo systemctl restart k3s-agent` (trên VM storage là `k3s`) |
| Executor `stream-detect` mới `Pending`, hoặc có executor cũ sau khi node khởi động lại | `make vm-stream-clean` (xoá executor có `spark-app-selector` khác driver hiện tại) |
| Pod `entity operator` của Strimzi lên VM batch và ăn RAM (VM batch sát trần 4900 MiB) | Dời sang VM storage bằng cách thêm affinity vào Kafka CR (chưa nằm trong Makefile, đã dùng tay khi dựng thật): `kubectl patch kafka bigd-kafka -n kafka --type merge -p '{"spec":{"entityOperator":{"template":{"pod":{"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"bigd.role/storage","operator":"Exists"}]}]}}}}}}}}'`; chạy lại `make deploy-kafka ...` sẽ ghi đè về mặc định nên patch lại sau đó |
| MongoDB `OOMKilled` | Standalone: limit đã là 768Mi (#82); nếu vẫn bị, xem `kubectl describe pod` xem còn probe `mongosh` không (chart mặc định). Replica set dùng probe `tcpSocket` nên không dính; nếu node khựng thì kiểm `soft lockup` ở bước 1 |
| `ct.raw` tụt thấp, `ping` giữa VM 1 đến 2 giây | Đường Tailscale đang qua relay (`via DERP`): chờ đường thẳng hoặc dùng bố cục một site (`VM_MINIO_VMS="2 3"`), collector tự đặt cạnh `certstream-server` |
| Webhook Spark Operator từ chối job vì node selector | Chỉ đặt `nodeSelector` ở driver và executor (đã sửa #81); không thêm `spec.nodeSelector` vào manifest tự viết |
| VM khựng định kỳ | `soft lockup` trong `journalctl -k`: VirtualBox trên Hyper-V; tắt Hyper-V ở máy chủ rồi bật lại VM |

## Việc còn lại

- Chạy thử MinIO distributed trên cụm (cùng LAN): RAM thật của pod, ghi/đọc, mất một VM (mục "MinIO distributed").
- Đo lại speed layer sau #84 và #85 (`ct.scored`, nhiều executor).
- Thử tắt hẳn một VM (đã thử xoá pod broker: ISR đủ lại sau 137 giây).
- Prometheus, Grafana, Spark Operator, Strimzi operator chưa ghim (chạy ở node nào cũng được); quyết định đặt ở VM1.
- Cập nhật `docs/benchmarks/scaling.md` bằng số đo trên cụm mới; đo độ trễ mạng Tailscale giữa các VM.
- Ngân sách RAM 26 GiB (test trong `tests/deploy`) tách thành ngân sách theo VM.

## Chuyển node khi VM chết (collector và certstream-server)

Tối 19/12 (cụm 2 site) collector bị ghim vào VM `serving` ở xa nên đẩy cả luồng chứng chỉ qua relay khoảng 25 KiB/s: `ct.raw` tụt từ 602 xuống 48 bản ghi/giây, và phải `kubectl patch` tay collector sang VM lưu trữ (sau đó xả backlog khoảng 1.977 bản ghi/giây). Không còn phải patch tay:

- collector không có `nodeSelector`; `podAffinity` preferred (cùng hostname) với `certstream-server` đặt nó cạnh server khi có thể;
- `certstream-server` dùng `nodeAffinity` preferred cho `bigd.role/storage` (lite, `NODE_PIN=on`) thay cho `nodeSelector`;
- hai pod có toleration `not-ready` và `unreachable` với `tolerationSeconds: 30` thay cho 300 giây mặc định.

Đã có cấu hình và test (`tests/ingestion/test_failover.py`), **chưa chạy lại trên cụm**. Kiểm khi có cụm: tắt VM của pod, đo thời gian pod chạy lại ở node khác và tốc độ `ct.raw`. Chi tiết: `docs/benchmarks/ingestion.md`.
