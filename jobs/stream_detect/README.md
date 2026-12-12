# stream_detect

Speed layer: Kafka `ct.raw` → điểm 0–100 + `reasons[]` (`scamradar_core`) → Kafka `alerts.v1`, MongoDB
(`alerts`, `domains.speed`), Redis (`top:suspicious:1h`, `cnt:{brand}:{minute}`).

Luồng: `parse_ct_raw` → `withWatermark(event_time)` + `dropDuplicatesWithinWatermark(sha256)` →
`explode_names` → `score_names` (UDF, brands.yaml broadcast) → `track_domains`
(`applyInPandasWithState`, state theo domain gốc, timeout theo event time).

| Truy vấn | Output mode | Vì sao | Sink |
| --- | --- | --- | --- |
| alerts | update | state phát ra dòng khi domain mới hoặc điểm tăng, không cần chờ hết watermark | `foreachBatch`: Kafka + MongoDB + Redis |
| counts | update | chỉ ghi các cặp (thương hiệu, phút) đổi giá trị, `SET` tuyệt đối nên ghi lại vô hại; append sẽ chờ hết watermark, complete ghi lại mọi cặp | `foreachBatch`: Redis |

Checkpoint: `$CHECKPOINT_BASE/alerts` và `$CHECKPOINT_BASE/counts`. `spark.sql.shuffle.partitions`
(6) quyết định số state store, không đổi được khi đã có checkpoint: muốn đổi thì xoá checkpoint.
Biến môi trường: xem docstring của `job.py`. Chạy trên cụm: `make secrets-stream-detect deploy-stream-detect`.
Python của image là 3.10: không dùng `datetime.UTC` và cú pháp 3.11 trong code chạy trên executor.
