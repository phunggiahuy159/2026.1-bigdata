# Báo cáo: phát hiện website lừa đảo mạo danh thương hiệu Việt từ Certificate Transparency

Nhóm 19, IT4043E. Số đo lấy từ `docs/benchmarks/*.md` (chạy trên cụm kind `bigd`, tháng 12/2026). Domain đáng ngờ luôn viết dạng vô hiệu hoá (`hxxps://abc[.]com`); không domain nào từ luồng chứng chỉ bị mở hay truy cập.

## 1. Problem Definition

Chi tiết: `docs/report/problem-definition.md`.

- **Bài toán.** Trang lừa đảo mạo danh ngân hàng, ví điện tử, cửa hàng Việt thường xin chứng chỉ TLS trước khi hoạt động, và mọi chứng chỉ công khai đều được ghi vào Certificate Transparency (CT). Hệ thống đọc luồng CT, chấm điểm từng domain đăng ký mới (eTLD+1) theo danh sách thương hiệu Việt, cảnh báo trong vài giây (speed layer) và chấm lại hằng ngày bằng mô hình dùng thêm lịch sử và hạ tầng (batch layer).
- **Vì sao là big data.** Nguồn tự dựng cho khoảng 320 chứng chỉ/giây (đo 3,5 phút), tức khoảng 27,6 triệu/ngày nếu chạy cả ngày; đọc CT tốn khoảng 2,05 MB/giây vào (khoảng 177 GB/ngày). Chỉ 20/22.114 chứng chỉ (0,09%) trong mẫu 60 giây có tên `.vn`; nhãn dương chiếm 292/177.541 domain (0,16%).
- **Hai thang thời gian.** Cảnh báo phải nhanh (streaming); bằng chứng tốt nhất (tuổi domain, cấp lặp lại, hạ tầng chung) cần nhiều ngày lịch sử (batch). Điểm hai tầng được gộp trong MongoDB `domains`.
- **Phạm vi.** Trong: chứng chỉ của domain đăng ký, thương hiệu trong `data/reference/brands.yaml`, cảnh báo và dashboard. Ngoài: mở hay tải trang đáng ngờ, gỡ bỏ, phân tích nội dung trang, phishing qua email/SMS.

## 2. Kiến trúc Lambda

Sơ đồ và lý do chọn: `docs/report/architecture.md` (P1). Luồng chính:

```
certstream-server-rust → collector → Kafka ct.raw ─┬─ stream_bronze → Iceberg bronze.ct_certs ─ batch_silver → batch_features → batch_graph / batch_ml → gold.*
                                      ct.dlq       └─ stream_detect → alerts.v1 + MongoDB domains.speed + Redis
                                                                                              MongoDB domains.batch ← batch_ml
                                                                                              serving (Streamlit) đọc MongoDB
```

Hạ tầng: cụm kind `bigd`, Spark 3.5.9 (spark-operator), Iceberg v2 qua Lakekeeper trên MinIO, MongoDB, Redis. Giám sát bằng Prometheus và Grafana, điều phối batch bằng Airflow (mục 4.7). Mọi job chạy với RAM nhỏ (driver 1g, 1 executor).

## 3. Nguồn dữ liệu

Chi tiết: `docs/report/data-source.md`, `docs/benchmarks/ingestion.md`.

| Đại lượng | Giá trị đo |
| --- | --- |
| Tốc độ vào `ct.raw` | khoảng 320 cert/giây (3,5 phút); 367 cert/giây trên nguồn hosted (60 giây) |
| JSON thô | khoảng 1.457 B/cert |
| Kafka trên đĩa (zstd) | khoảng 287 B/cert |
| Bronze Parquet (zstd) | khoảng 126 B/dòng; khoảng 3,5 GB/ngày ở tốc độ đầy đủ (ngoại suy) |
| `.vn` | 20/22.114 chứng chỉ (0,09%), mẫu ngắn trên nguồn hosted |

CertStream.dev trả `HTTP 401` ngày 11/12 và đóng ngày 13/12/2026, nên hệ thống đọc từ `certstream-server-rust` tự dựng, ghim digest (`ingestion/k8s/certstream-server.yaml:52`). Thu thập chỉ chạy 01:00–07:00 giờ VN (`ingestion/k8s/collect-schedule.yaml`), giảm băng thông vào từ khoảng 177 xuống khoảng 44 GB/ngày.

## 4. Triển khai từng tầng

### 4.1 Ingestion (P2)
- Collector ghi Kafka `ct.raw` (key = sha256, idempotent, `acks=all`, zstd); bản ghi lỗi vào `ct.dlq`; trùng được chấp nhận ở nguồn và khử ở phía sau theo sha256.
- `stream_bronze` ghi Iceberg bằng `foreachBatch`; khoá `(job, query_id, batch_id)` trong snapshot (`jobs/stream_bronze/sink.py:40-66`) giúp ghi lại không trùng.
- Số đo: batch 20.000 dòng/30 giây (khoảng 660 dòng/giây, nhanh hơn collector 320); DLQ 0,9–1,2% ở ba batch đầu (cert không có tên), sau khi sửa batch 7–27 đều 0 lỗi; checkpoint khoảng 15 MB sau 27 batch.
- **Exactly-once đã chứng minh:** kill driver 4 lần ngay sau commit Iceberg, đối chiếu với Kafka trong khoảng offset cố định: 240.000 dòng bảng = 240.000 bản ghi Kafka, 240.000 (partition, offset) khác nhau, sha256 thiếu/thừa 0/0, không (query_id, batch_id) nào commit hai lần (`docs/benchmarks/ingestion.md`, mục thí nghiệm exactly-once).
- Driver `stream-bronze` từng bị `OOMKilled` sau khoảng 15 phút (23 lần chạy lại); sau sửa `committed()` chỉ quét snapshot ở batch đầu, giới hạn trạng thái UI, trigger 60 giây: bộ nhớ phẳng khoảng 0,82 GB, chạy hơn 37 phút, không tăng RAM.
- Enrichment v1 (`enrichment/`): DNS A/AAAA/NS/MX chỉ qua resolver, ASN từ iptoasn ghim sha256; 4 truy vấn trong 0,18 giây cho một domain thử. **Mới merge, chưa deploy** nên `silver.enrichment` chưa có dữ liệu.

### 4.2 Speed layer (P3, `jobs/stream_detect`)
Khử trùng bằng `withWatermark` + `dropDuplicatesWithinWatermark(sha256)`, đếm theo cửa sổ 1 phút và 1 giờ, phát hiện theo domain bằng `applyInPandasWithState` (trạng thái, timeout), ghi cảnh báo vào Kafka `alerts.v1`, MongoDB và Redis. Số đo (`docs/benchmarks/streaming.md`, `docs/report/speed-layer.md`):

| Watermark | Bản trễ bị bỏ | Bộ nhớ state (max) |
| --- | --- | --- |
| 1 phút | 4,46% | 70,5 MB |
| 5 phút | 2,17% | 230,4 MB |
| 15 phút | 0,23% | 304,5 MB |

Đo cục bộ trên 1,3 triệu chứng chỉ thật của `ct.raw`, trong đó 5% bị làm trễ 0–20 phút **có chủ ý** (độ trễ là giả lập, không phải quan sát). Watermark dài giữ nhiều bản trễ hơn nhưng chậm đóng cửa sổ đúng bằng độ trễ đó và tốn state gấp khoảng 4,3 lần từ 1 lên 15 phút.

Độ trễ đầu cuối (chứng chỉ vào `ct.lat` đến cảnh báo ở `alerts.lat`, topic và collection thử riêng, 1 core): p50 12 giây, p95 17 giây ở 10 cert/giây; p50 17 giây, p95 27 giây ở 30 cert/giây; quá tải ở 100 cert/giây (p50 67 giây). **Mục tiêu "vài giây" không đạt**: một core chỉ chịu khoảng 10–30 cert/giây trong khi nguồn thật là khoảng 320 cert/giây, nên job thật cần thêm executor và chấm điểm một lần thay vì hai. Trigger 2 giây cho kết quả tệ hơn (p50 24,6 giây) và chưa giải thích được. Thí nghiệm kill driver của `stream_detect` **chưa chạy**.

### 4.3 Batch layer (P4, `jobs/batch_silver`, `batch_features`, `batch_maintenance`)
Chạy trên cụm 12/12/2026, mỗi job driver 1g + 1 executor 1g (`docs/benchmarks/batch.md`, mục A). RAM `available` thấp nhất 10,6 GB.

| Job | Thời gian | Kết quả |
| --- | --- | --- |
| batch_silver, 6 phút bronze | 192 giây | 96.473 dòng `silver.cert_domains` |
| batch_silver, 18 phút bronze | 248 giây | +396.080 dòng (tổng 628.720) |
| batch_features, ngày 2026-12-12 | 353 giây | 282.254 dòng `silver.domain_features` |
| batch_gold | 71 giây | `gold.domain_history` 282.254 dòng |

Executor 1g + overhead 512m bị `OOMKilled` ở các cửa sổ 6–60 phút; overhead 1g chạy được cửa sổ 6 và 18 phút. Chưa đo trên cả ngày bronze.

### 4.4 Graph (P4, `jobs/batch_graph`)
GraphFrames (`connectedComponents`, `pageRank`) gom domain thành chiến dịch: 74 chiến dịch, 773 domain, lớn nhất 41 domain, 116 giây. Vì `silver.enrichment` chưa có, đồ thị dùng nguồn dự phòng `token` (cùng thương hiệu, CA, ngày đầu thấy), **chưa phải** liên kết theo NS/IP/ASN. Hai trong ba chiến dịch lớn nhất là khớp nhầm của bộ so khớp thương hiệu với từ khoá ngắn (`namabank`, `timo`).

### 4.5 ML (P5, `jobs/batch_ml`)
Nhãn chủ yếu là **nhãn yếu theo luật** (292 dương, 177.249 âm), thêm 3.008 nhãn Safe Browsing (11 dương, 2.997 âm yếu) sau khi tra 11.419 domain; với 3 mẫu dương Google có đặc trưng, mô hình luật bỏ sót cả 3 (xem mục 7). Tập huấn luyện 141.982 dòng, kiểm tra 35.559 (62 dương), chia theo hash domain vì mới có một ngày đặc trưng. Điểm: 282.254 domain được chấm vào `gold.domain_scores` và khối `batch` của MongoDB.

| Mô hình | Đặc trưng | PR-AUC | Precision @0,5 | Recall @0,5 |
| --- | --- | --- | --- | --- |
| LogisticRegression | đầy đủ | 0,997 | 1,000 | 1,000 |
| GBT | đầy đủ | 1,000 | 1,000 | 1,000 |
| LogisticRegression | bỏ tín hiệu của luật | 0,379 | 0,929 | 0,210 |

Hai dòng đầu **không** chứng minh phát hiện được phishing thật (xem mục 7, rò rỉ nhãn). Chuỗi thời gian theo thương hiệu theo giờ: 269 dòng `gold.alert_hourly`, 0 đột biến.

### 4.6 Serving (P5, `serving/`)
Dashboard Streamlit đọc MongoDB; chỉ hiển thị domain dạng vô hiệu hoá, không có liên kết bấm được. Kịch bản demo: `docs/report/demo-script.md`. Chưa có số đo độ trễ của dashboard.

### 4.7 Giám sát và điều phối (P1, P4)
- **Giám sát.** Prometheus (giữ 2 ngày, không Alertmanager) và Grafana cùng namespace `monitoring` (`deploy/monitoring/`, `make deploy-monitoring`); dashboard `ScamRadar - vận hành` có 10 panel: cert/giây vào collector, ghi `ct.raw`, độ trễ micro-batch, `inputRate`, cảnh báo `alerts.v1`, collector đang kết nối, tuổi tin nhắn cuối, offset `ct.raw`, lag consumer group. Nguồn số đo: collector `:9100/metrics`, driver Spark `:4040/metrics/prometheus`, `kafka-exporter` của Strimzi. RAM đo 13/12/2026: Grafana 255 MiB (limit nâng lên 384 MiB), Prometheus 58 MiB, kafka-exporter 29 MiB.
- **Điều phối.** Airflow một pod (`airflow standalone`, SQLite, LocalExecutor, replicas 0 mặc định, `make airflow-up`/`airflow-down`; RAM đo 1,1 GiB khi chạy). DAG `scamradar_daily` (`orchestration/dags/scamradar_daily.py`) chạy 01:00 UTC (08:00 giờ VN) cho ngày UTC liền trước, tạo tuần tự 7 SparkApplication (silver, features, gold, graph, score, campaigns, timeseries), mỗi bước driver 1g + 1 executor 1g, kiểm RAM trống trước và trong khi chờ (dưới 8 GB thì dừng chuỗi), luôn xoá app khi xong. Lát thử 12/12 06:00–06:06 UTC chạy trọn 7 bước, RAM trống thấp nhất khoảng 10 GB (Lesson 06).

## 5. Đối chiếu checklist Spark của môn

| Mục | Nơi làm | Số đo / ghi chú |
| --- | --- | --- |
| Window (cửa sổ thời gian) | `jobs/stream_detect/job.py:65`, `:79` (1 phút, 1 giờ) | |
| Window function (lag, rolling) | `jobs/batch_features/transforms.py:90-103`, `jobs/batch_timeseries/transforms.py:52` | baseline 24 giờ |
| Pivot | `jobs/batch_features/gold.py:128-141` (pivot và unpivot) | |
| UDF | `jobs/batch_features/transforms.py:50-58` (`analyze_udf`) | |
| Custom aggregation | `jobs/stream_detect/state.py:30` (`applyInPandasWithState`, gộp theo domain); chưa có UDAF riêng | chưa có UDAF |
| Broadcast / sort-merge join | `jobs/batch_maintenance/benchmark.py:162-180`; broadcast brands ở `jobs/stream_detect/job.py:113` | 0,47 s so với 1,79 s (nhanh 3,8 lần); shuffle 0,1 MB so với 26,7 MB |
| Partition pruning | `jobs/batch_silver/ddl.py:33` (`days(cert_ts)`), `jobs/batch_features/transforms.py:67`, `benchmark.py:227` | đọc 1/14 file so với 32/32; 0,08 s so với 0,16 s |
| Bucketing | `jobs/batch_features/ddl_gold.py:21`, `jobs/batch_silver/ddl.py:33`, `benchmark.py:193` | 0,53 s so với 1,04 s; shuffle 0,1 MB so với 12,1 MB |
| Caching | `jobs/batch_ml/job.py:69`, `jobs/batch_ml/model.py:110`, `jobs/stream_bronze/sink.py:97`, `benchmark.py:267` | 0,54 s so với 6,83 s (ba action) |
| Explain | `benchmark.py:86`, kết quả trong `docs/benchmarks/batch.md` (`explain("formatted")` cho từng cấu hình) | |
| Output mode | `jobs/stream_detect/job.py:119` (append), `:131` (update), `:145` (complete) | |
| Watermark | `jobs/stream_detect/transform.py:71`, đo ở `jobs/stream_detect/bench/watermark.py` | 1/5/15 phút: bỏ 4,46% / 2,17% / 0,23%; state 70 / 230 / 305 MB |
| State | `jobs/stream_detect/state.py:30-80` (state và timeout theo watermark) | |
| Exactly-once | `jobs/stream_bronze/sink.py:40-66`, `jobs/stream_bronze/eos_check.py` | 4 lần kill, 240.000 = 240.000, trùng 0, mất 0 |
| MLlib | `jobs/batch_ml/model.py:80-93` (Pipeline, LogisticRegression, GBT, CrossValidator) | xem 4.5 |
| GraphFrames | `jobs/batch_graph/transforms.py:94-96` | 74 chiến dịch |
| Time series | `jobs/batch_timeseries/transforms.py:18-52` | 269 dòng, 0 đột biến |

Số đo kỹ thuật (broadcast, bucketing, pruning, caching) chạy trên dữ liệu tổng hợp 3 triệu dòng, `local[2]`, AQE tắt; xu hướng đáng tin, số tuyệt đối trên cụm sẽ khác.

## 6. Lessons Learned

| # | Chủ đề | File | Người viết |
| --- | --- | --- | --- |
| 01 | Data Ingestion | `docs/lessons/01-data-ingestion.md` | P2 |
| 02 | Spark Processing | `docs/lessons/02-spark-processing.md` | P4 |
| 03 | Stream Processing | `docs/lessons/03-stream-processing.md` | P3 |
| 04 | Data Storage | `docs/lessons/04-data-storage.md` | P4 |
| 05 | System Integration | `docs/lessons/05-system-integration.md` | P5 |
| 06 | Performance Optimization | `docs/lessons/06-performance-optimization.md` | P4 |
| 07 | Monitoring & Debugging | `docs/lessons/07-monitoring-debugging.md` | P1 |
| 08 | Scaling | `docs/lessons/08-scaling.md` | P1 |
| 09 | Data Quality & Testing | `docs/lessons/09-data-quality-testing.md` | P3 |
| 10 | Security & Governance | `docs/lessons/10-security-governance.md` | P5 |
| 11 | Fault Tolerance | `docs/lessons/11-fault-tolerance.md` | P2 |

## 7. Hạn chế và việc chưa làm

- **Rò rỉ nhãn của model.** Nhãn sinh từ luật trên cùng các đặc trưng mà mô hình "đầy đủ" nhìn thấy (`brand_matched`, `keyword_count`, `risky_tld`, `has_confusables`, `brand_distance`), nên PR-AUC 0,997–1,000 chỉ cho thấy mô hình tái tạo luật. Chỉ số thật hơn là dòng "bỏ tín hiệu của luật": recall 0,21 (13/62 dương) ở precision 0,93, và vẫn là nhãn luật. Bộ kiểm tra chỉ có 62 mẫu dương. Chưa so được với điểm luật của speed layer.
- **Safe Browsing.** Đã tra 11.419 domain (8.419 có cảnh báo, 3.000 mẫu lành) qua `labeling/safebrowsing.py`; Google chỉ đánh dấu 11 domain (`SOCIAL_ENGINEERING`). Mô hình huấn luyện bằng nhãn luật bỏ sót 0/3 mẫu dương có đặc trưng, nên rò rỉ nhãn chưa sửa được và chưa nêu được độ chính xác với phishing thật. Chưa có nhãn tay. Cần tra lại sau vài ngày và thêm nhãn tay gán chéo.
- **Airflow.** Có DAG `scamradar_daily` nhưng pod tắt mặc định (replicas 0) để giữ RAM; mới chạy trọn một lát 6 phút (12/12 06:00–06:06 UTC), chưa chạy cả ngày theo lịch, và run theo lịch ngoài ý muốn đã phải xoá tay (Lesson 06).
- **Trino.** Chưa dùng; bảng Iceberg chỉ truy vấn bằng Spark.
- **Grafana và Prometheus.** Đã có dashboard 10 panel nhưng không có Alertmanager, chưa có luật cảnh báo; lag theo consumer group trống với job Spark vì Spark không commit offset; job streaming chỉ lên dashboard khi bật PrometheusServlet trong `sparkConf`.
- **Enrichment chưa chạy trên cụm**, nên `silver.enrichment` rỗng và đồ thị dùng nguồn `token`. MX chưa có cột trong hợp đồng (đề xuất thêm `mx_records ARRAY<STRING>`). Enrichment chưa đọc MongoDB `domains`.
- **Backfill CT tiles** chưa có trong `ingestion/`, nên bronze mới chỉ có dữ liệu những ngày collector chạy, chưa có 7 ngày lịch sử.
- **Dữ liệu ngắn.** Collector chạy theo đợt 6 giờ/ngày; batch mới trên vài chục phút bronze; chưa đo cả ngày. Sự kiện 11/11 chưa phân tích được vì không có dữ liệu quanh ngày đó.
- **Fault tolerance mới chứng minh một ca.** Kill driver `stream_bronze` (4 lần, dữ liệu đứng yên). Chưa kill executor, broker Kafka, MinIO, hay kill khi collector đang ghi; `stream_detect` chưa có thí nghiệm kill driver.
- **Speed layer.** Độ trễ p50 12 giây ở 10 cert/giây, chưa đạt "vài giây"; một core chỉ chịu 10–30 cert/giây so với khoảng 320 cert/giây thật; độ trễ trong bảng watermark là giả lập, không quan sát.
- **Nhiễu so khớp thương hiệu.** Từ khoá ngắn (`namabank`, `timo`) khớp nhầm; cần siết ở `scamradar_core.match_brand` (P3).
- **CronJob lịch thu thập** chưa được quan sát chạy thật vào 01:00 và 07:00 giờ VN.
