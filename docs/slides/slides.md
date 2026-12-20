---
marp: true
theme: default
paginate: true
lang: vi
header: "ScamRadar VN · IT4043E · Nhóm 19"
style: |
  section { font-size: 26px; }
  table { font-size: 21px; }
  code { font-size: 0.85em; }
---

# ScamRadar VN
### Phát hiện sớm website lừa đảo mạo danh thương hiệu Việt từ Certificate Transparency

Hệ thống Lambda: CertStream → Kafka → Spark → Iceberg / MongoDB / Redis → Streamlit

Nhóm 19 · Big Data Storage and Processing

*Mọi domain trong slide đều viết dạng vô hiệu hoá (`hxxps://abc[.]com`). Không domain nào bị mở.*

---

## 1. Vấn đề

- Trang lừa đảo mạo danh ngân hàng, ví điện tử, sàn thương mại thường xin chứng chỉ TLS **trước khi** có nạn nhân.
- Mọi chứng chỉ công khai đều được ghi vào Certificate Transparency (CT) → tên domain mới xuất hiện sớm, ví dụ `hxxps://abc-bank[.]top`.
- Mục tiêu: đọc luồng CT, chấm điểm từng domain theo danh sách thương hiệu Việt, **cảnh báo trong vài giây** và chấm lại hằng ngày bằng mô hình có lịch sử.
- Không truy cập trang nghi vấn, chỉ phân tích tên và hạ tầng.

---

## 2. Vì sao là bài toán big data

| Đại lượng | Số đo thật |
| --- | --- |
| Tốc độ vào `ct.raw` | khoảng 320 chứng chỉ/giây (đo 3,5 phút) |
| Nếu chạy cả ngày | khoảng 27,6 triệu chứng chỉ/ngày (tính: 320 × 86.400) |
| Mạng vào từ CT | 2,05 MB/s, khoảng 177 GB/ngày |
| Bronze Parquet | khoảng 126 B/dòng, khoảng 3,5 GB/ngày (ngoại suy) |
| Chứng chỉ có tên `.vn` | 20 / 22.114 (0,09%) |

Kim trong đống cỏ: nhãn dương chỉ chiếm **0,16%** (292 / 177.541 domain có nhãn).

---

## 3. Nguồn dữ liệu

- CertStream.dev ngừng phục vụ (HTTP 401 ngày 11/12, đóng ngày 13/12/2026) → **tự dựng** `certstream-server` trong cụm, cùng định dạng, ghim theo digest.
- Chỉ thu 01:00–07:00 giờ Việt Nam: mạng vào giảm từ khoảng 177 GB còn khoảng 44 GB/ngày.
- `ct.raw` giới hạn 5,25 GiB; vào bronze ít DLQ: chứng chỉ không có tên là dữ liệu hợp lệ, không phải lỗi (sau sửa, 0 bản ghi DLQ ở các lô 7–27).

---

## 4. Kiến trúc Lambda

```
CertStream ─▶ Kafka ct.raw ─┬─▶ Speed: stream_detect ─▶ alerts.v1 · MongoDB · Redis ─┐
                            │                                                         ├─▶ Streamlit
                            └─▶ Batch: bronze → silver → gold (Iceberg/MinIO)         │
                                 └▶ ML + time series ─▶ MongoDB (khối batch) ─────────┘
```

- Hợp đồng dữ liệu trong `contracts/` (Kafka, Iceberg, MongoDB, Redis) giữ các tầng độc lập.
- Phát triển trên kind một node, RAM nhỏ (driver 1g, một executor 1g); **demo trên k3s 3 VM** (slide 5–7).
- Giám sát: Prometheus + Grafana (dashboard 10 panel: cert/giây, độ trễ micro-batch, cảnh báo, lag). Điều phối: Airflow, DAG `scamradar_daily` chạy 7 bước batch tuần tự lúc 01:00 UTC; Airflow tắt khi không dùng (1,1 GiB).

---

## 5. Triển khai demo: 3 VM k3s trên 2 laptop

- 3 VM Ubuntu (4 vCPU, khoảng 4,9 GB RAM mỗi VM) trên 2 laptop, nối bằng Tailscale; k3s, `PROFILE=lite` (request tính từ manifest, test trong `tests/deploy`).
- Vai node theo nhãn `bigd.role/*`, ghim bằng `NODE_PIN=on`:

| Node | Nhãn | Chạy |
| --- | --- | --- |
| Storage | storage, kafka | MinIO, Lakekeeper + PostgreSQL, certstream-server, 1 broker |
| Batch | batch, streaming, stream-exec, kafka | executor stream-detect, job batch, 1 broker |
| Serving | serving, streaming, kafka | MongoDB, Redis, Streamlit, collector, driver stream-detect, 1 broker |

- Không có registry: `make vm-load` đẩy image qua ssh vào từng VM.

---

## 6. Cái gì phân tán thật, cái gì còn một bản

| Thành phần | Trạng thái |
| --- | --- |
| Kafka | **3 broker**, RF 3, `min.insync.replicas` 2, rack awareness. Đã thử lỗi |
| Spark streaming | driver ở VM serving, executor ở VM batch (và serving); cấu hình 2 executor |
| MinIO distributed | 3 pod × 2 ổ, erasure coding: **có cấu hình và test, chưa chạy** |
| MongoDB PSA | primary + secondary + arbiter: **có cấu hình và test, chưa chạy** |
| Một bản duy nhất | Lakekeeper + PostgreSQL, Redis, k3s server (VM storage) |

Chịu được mất **một** VM với Kafka; MinIO, Redis, catalog vẫn là điểm chết đơn cho tới khi bật chế độ phân tán.

---

## 7. Số đo trên cụm 3 VM (19/12/2026, một lần chạy)

- `ct.raw` vào **602,7 bản ghi/giây** (trước: khoảng 320). Độ trễ cảnh báo trước bản sửa: p50 567 s, p95 785 s.
- Sau bản sửa chấm điểm một lần (`ct.scored`) và nhiều executor: **đo hôm demo**, chưa có số.
- **Chịu lỗi:** xoá pod broker ở VM serving → `ct.raw` vẫn tăng (24.773 bản ghi trong 76 s), `stream_detect` vẫn `RUNNING`, ISR đủ lại sau **137 s**.

| Batch trên VM | Thời gian | Kết quả |
| --- | --- | --- |
| silver | 905 s | 591.132 dòng |
| features | 1.816 s | 281.868 dòng |
| gold / graph | 345 s / 548 s | 72 chiến dịch |

Features chậm khoảng 5 lần so với một node (353 s): một executor, một core, UDF Python. Bước `score` lỗi vì mạng giữa hai site, không phải lỗi job.

---

## 8. Bài học từ cụm hai site

- Tối 19/12 VM serving ở xa, nối qua relay Tailscale khoảng 25 KiB/s.
- Collector ghim ở VM xa, certstream-server ở VM storage → cả luồng chứng chỉ qua relay: `ct.raw` tụt **602 → 48 bản ghi/giây**.
- Driver Spark xa executor: mỗi micro-batch mất vài phút, 0 cảnh báo trong 10 phút.
- Rút ra: đường dữ liệu nặng (collector, Kafka, driver, executor, lưu trữ) phải **cùng một site**; chỉ phần serving nhẹ được ở xa.
- Đã sửa bằng affinity mềm và toleration 30 s (cấu hình + test, chưa chạy lại trên hai site). MinIO distributed và Mongo PSA chỉ bật khi cùng LAN.

---

## 9. Tầng speed (Spark Structured Streaming)

- Đọc `ct.raw`, khử trùng theo `sha256`, chấm điểm luật 0–100 kèm lý do, trạng thái theo domain.
- Ghi `alerts.v1`, MongoDB (`alerts`, `domains.speed`) và Redis, đều idempotent.
- **Watermark 1 / 5 / 15 phút** (1,3 triệu chứng chỉ thật, 5% bị làm trễ có chủ ý): bỏ 4,46% / 2,17% / 0,23%; state 70 / 230 / 305 MB.
- **Độ trễ đầu cuối** (1 core): p50 12 s, p95 17 s ở 10 cert/s; p50 17 s ở 30 cert/s; quá tải ở 100 cert/s.
- Mục tiêu "vài giây" **chưa đạt**: một core chỉ chịu 10–30 cert/s, nguồn thật 320–602 cert/s. Số đo sau `ct.scored` và nhiều executor: đo hôm demo. Chưa thử giết driver của tầng speed.

---

## 10. Tầng batch (Iceberg trên MinIO)

| Job | Kết quả (12/12/2026, cụm thật) | Thời gian |
| --- | --- | --- |
| batch_silver | 628.720 dòng `silver.cert_domains` | 177–248 giây/lát |
| batch_features | 282.254 dòng đặc trưng | 353 giây |
| batch_gold | 282.254 lịch sử, 83 dòng thương hiệu | 71 giây |
| batch_graph | 74 chiến dịch, 773 domain | 116 giây |

RAM trống thấp nhất khi chạy: 10,6 GB. Executor phải tăng overhead lên 1g sau nhiều lần `OOMKilled`.

---

## 11. Tối ưu Spark (số đo cục bộ, dữ liệu tổng hợp)

| Kỹ thuật | Trước | Sau |
| --- | --- | --- |
| Broadcast join (bảng 4.000 dòng) | 1,79 s · shuffle 26,7 MB | 0,47 s · 0,1 MB |
| Bucketing `bucket(32, domain)` | 1,04 s · 12,1 MB | 0,53 s · 0,1 MB |
| Partition pruning `days(cert_ts)` | 32/32 file | 1/14 file |
| Cache kết quả dùng 3 lần | 6,83 s | 0,54 s |

3 triệu dòng, `local[2]`: xu hướng đáng tin, số tuyệt đối trên cụm sẽ khác.

---

## 12. Demo Streamlit (phần P5)

1. **Feed cảnh báo**: mới nhất trước, lọc theo điểm và thương hiệu (lọc ngay trong truy vấn MongoDB).
2. **Chi tiết cảnh báo**: điểm, lý do, điểm hiệu lực của domain.
3. **Gộp điểm speed và batch**: batch ghi đè speed; cột chênh lệch cho thấy chỗ hai tầng bất đồng.
4. **Chiến dịch**: nhóm domain cùng hạ tầng, IP và nameserver đều vô hiệu hoá.

An toàn: không có link bấm được; test tự quét mọi trang tìm domain, IP hay `http(s)://` thô. Trên dữ liệu thật (khoảng 1.000 cảnh báo): 0 giá trị thô.

---

## 13. Nhãn và mô hình

- Nhãn chính vẫn là **nhãn yếu theo luật** (`labeling/RULES.md`): 177.249 benign, 292 phishing.
- Safe Browsing (chỉ gửi chuỗi URL tới API của Google, không mở domain): tra 11.419 domain theo lô 500, Google đánh dấu **11** domain (0,10%, `SOCIAL_ENGINEERING`); ghi 3.008 nhãn (11 phishing, 2.997 benign yếu). "Không bị đánh dấu" không được coi là sạch.
- Spark MLlib: Pipeline (điền thiếu, ghép vector, chuẩn hoá) + CrossValidator 3 fold theo PR-AUC; LogisticRegression và GBT.
- Chấm điểm: 282.254 domain ghi vào `gold.domain_scores` và khối `batch` của MongoDB theo quy tắc hợp nhất trong contract.

---

## 14. Kết quả mô hình — và vì sao không được tin quá

| Mô hình | Đặc trưng | PR-AUC | Precision | Recall |
| --- | --- | --- | --- | --- |
| LogisticRegression | đầy đủ | 0,997 | 1,00 | 1,00 |
| GBT | đầy đủ | 1,000 | 1,00 | 1,00 |
| LogisticRegression | **bỏ tín hiệu của luật** | 0,379 | 0,93 | 0,21 |

- **Rò rỉ nhãn:** nhãn sinh từ chính các đặc trưng mô hình nhìn thấy, nên điểm gần 1,0 chỉ chứng tỏ mô hình **bắt chước luật**, không chứng tỏ bắt được lừa đảo thật.
- Dòng cuối là ước lượng trung thực hơn: chỉ bắt 13/62 mẫu dương (bản nhãn gộp: PR-AUC 0,262, recall 0,19).
- **Nhãn độc lập chưa sửa được rò rỉ:** thêm Safe Browsing chỉ thêm 11 mẫu dương nên kết quả gần như cũ. Test bằng nhãn Google: mô hình huấn luyện bằng luật bỏ sót **0/3** mẫu dương có đặc trưng. Ba mẫu quá ít để ước lượng độ chính xác, chỉ cho thấy điểm cao ở trên không chuyển sang nhãn thật.
- Chia train/test theo **băm domain** vì mới có một ngày đặc trưng; có từ hai ngày sẽ tự chia theo thời gian.

---

## 15. Chuỗi thời gian

- Số cảnh báo theo thương hiệu theo giờ, điền giờ trống bằng 0, baseline trượt 24 giờ.
- Đột biến khi z ≥ 3, ít nhất 5 cảnh báo và có từ 6 giờ lịch sử.
- Chạy trên cụm: 269 dòng (thương hiệu, giờ), **0 đột biến**.
- Dữ liệu cảnh báo chưa phủ quanh 11/11 nên chưa phân tích được đợt sale này.

---

## 16. Lessons nổi bật

- **Python 3.10 trong image Spark, 3.11 ở máy dev:** test xanh nhưng job sẽ hỏng trên cụm; viết theo phiên bản của image và build tag riêng.
- **Hai bên cùng ghi một document MongoDB:** đặt quy tắc hợp nhất trong contract, so sánh "mới hơn" trong update pipeline, không `replaceOne`.
- **Exit 137 không có stack trace là container bị giết:** tăng `memoryOverhead` trước khi tăng heap (driver 384m → 768m).
- **Hiển thị domain nghi vấn:** vô hiệu hoá ở một chỗ gần dữ liệu và kiểm thử đầu ra đã render.

---

## 17. Hạn chế (nói thẳng)

- Nhãn yếu: Safe Browsing mới có 11 mẫu dương (domain mới chưa vào danh sách của Google); chưa có nhãn tay gán chéo; chưa so với baseline luật của tầng speed.
- Lịch sử ngắn: một ngày đặc trưng có nhãn; chưa chia theo thời gian, chưa phân tích đột biến 11/11.
- Tầng speed: p50 12 s ở 10 cert/s; trên 3 VM p50 567 s trước bản sửa, số sau sửa chưa có; chưa thử giết driver `stream_detect`.
- Phân tán: MinIO distributed và Mongo PSA mới có cấu hình, chưa chạy; Redis, Lakekeeper + PostgreSQL một bản; chỉ thử lỗi một ca (xoá pod broker).
- Airflow tắt mặc định, DAG mới chạy trọn một lát 6 phút; Grafana chưa có luật cảnh báo.
- Chiến dịch dùng nguồn dự phòng `token`; bộ so khớp thương hiệu còn nhiễu với từ khoá ngắn.
- Điểm batch ghi cho cả 282.254 domain: nên chỉ ghi trên một ngưỡng điểm.

---

## 18. Tóm tắt và bước tiếp

- Pipeline hoàn chỉnh từ chứng chỉ đến dashboard, chạy trên 3 VM k3s, mọi tầng có số đo thật.
- Điều tin được: kiến trúc, hợp đồng dữ liệu, an toàn hiển thị. Điều chưa tin được: độ chính xác phát hiện thật.
- Tiếp theo: tra lại Safe Browsing sau vài ngày và thêm nhãn tay → so với baseline luật → chia theo thời gian → ngưỡng ghi điểm batch.

**Cảm ơn! Hỏi đáp.**
