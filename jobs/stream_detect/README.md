# stream_detect

Speed layer: Kafka `ct.raw` → điểm 0–100 + `reasons[]` (`scamradar_core`) → Kafka `alerts.v1`, MongoDB
(`alerts`, `domains.speed`), Redis (`top:suspicious:1h`, `cnt:{brand}:{minute}`).

Luồng: `parse_ct_raw` → `withWatermark(event_time)` + `dropDuplicatesWithinWatermark(sha256)` →
`explode_names` → `score_names` (UDF, brands.yaml broadcast) → `track_domains`
(`applyInPandasWithState`, state theo domain gốc, timeout theo event time).

| Truy vấn | Output mode | Vì sao | Sink |
| --- | --- | --- | --- |
| alerts | append | mỗi dòng là cảnh báo đã chốt, không bao giờ bị sửa lại; state phát dòng ngay khi domain mới hoặc điểm tăng | `foreachBatch`: Kafka + MongoDB + Redis |
| counts | update | chỉ ghi các cặp (thương hiệu, phút) đổi giá trị, `SET` tuyệt đối nên ghi lại vô hại; append sẽ chờ hết watermark, complete ghi lại mọi cặp | `foreachBatch`: Redis |
| totals (`ENABLE_TOTALS=1`) | complete | bảng tổng nhỏ theo thương hiệu x giờ, ghi lại toàn bộ mỗi batch; complete giữ mọi nhóm trong state nên chỉ dùng khi số nhóm chặn trên | `foreachBatch`: in top 10 ra log |

Checkpoint: `$CHECKPOINT_BASE/{alerts,counts,totals}`; đổi output mode thì phải dùng checkpoint mới. `spark.sql.shuffle.partitions`
(6) quyết định số state store, không đổi được khi đã có checkpoint: muốn đổi thì xoá checkpoint.
Biến môi trường: xem docstring của `job.py`. Chạy trên cụm: `make secrets-stream-detect deploy-stream-detect`.
Python của image là 3.10: không dùng `datetime.UTC` và cú pháp 3.11 trong code chạy trên executor.

`SCORE_CACHE` (mặc định bật) nhớ điểm theo fqdn trong worker để các truy vấn không chấm lại cùng một tên; batch lớn hơn (`TRIGGER_SECONDS`) tăng thông lượng nhiều nhất (số đo trong `docs/benchmarks/streaming.md`).

`PREFILTER=1` (mặc định tắt) lọc rẻ phía JVM trước UDF để chỉ tên có thể khớp thương hiệu vào Python: không mất ca khớp thương hiệu nào trên tập đã đo, nhanh khoảng 5 lần ở local mode, nhưng bỏ cảnh báo không gắn thương hiệu (xem `docs/benchmarks/streaming.md`).
