# batch_features

`silver.cert_domains` -> `silver.domain_features` (DDL: `contracts/iceberg/silver.domain_features.sql`). Hạt: một dòng cho mỗi (domain gốc, `feature_date`).

Chạy theo ngày UTC `D`: đọc `cert_ts` trong `[D - 6 ngày, D + 1 ngày)` (lọc thẳng trên cột partition `days(cert_ts)`), tính đặc trưng, ghi bằng `overwritePartitions()` đúng partition `feature_date = D`. Chạy lại cùng kết quả, ngày khác không bị đụng tới. Nhiều ngày thì chạy lần lượt từng ngày.

| Nhóm | Cột | Kỹ thuật (`transforms.py`) |
| --- | --- | --- |
| Tần suất cấp cert | `cert_cnt_1h`, `cert_cnt_24h`, `cert_cnt_7d`, `secs_since_prev_cert` | hàm cửa sổ: `count` với `rangeBetween` 1 giờ / 24 giờ / 7 ngày, `lag` |
| Tuổi | `first_seen_date`, `seen_age_days` | cửa sổ `min` không biên (v1: chỉ trong 7 ngày đã đọc, chưa có `gold.domain_history`) |
| Quy mô | `subdomain_approx_cnt`, `max_san_count`, `max_label_count`, `validity_days`, `issuer_o`, `tld` | tổng hợp: `approx_count_distinct`, `max_by` lấy cert cuối ngày |
| Từ vựng | `label_length`, `hyphen_count`, `digit_ratio`, `label_entropy`, `is_idn`, `has_confusables`, `risky_tld`, `keyword_hits` | UDF gọi `scamradar_core.lexical_features` (cùng hàm với speed layer) |
| Thương hiệu | `brands`, `brand_id`, `brand_match_kind`, `brand_distance`, `is_official_domain`, `brand_rank` | UDF gọi `scamradar_core.match_brand`; `brand_rank` là `rank()` cửa sổ theo `brand_id` |

UDF (`analyze.py`) chạy một lần cho mỗi domain gốc trong ngày chứ không phải mỗi chứng chỉ. Danh mục thương hiệu nạp một lần mỗi worker Python từ `data/reference/brands.yaml` (có sẵn trong image, hoặc `SCAMRADAR_BRANDS`). Domain chính chủ (kể cả `other_domains` chưa xác minh) có `is_official_domain = true` và không bao giờ bị coi là mạo danh.

Các cột từ `max_label_count` trở đi là bổ sung tương thích ngược của contract (chỉ thêm cột); P5 đọc theo tên cột nên không ảnh hưởng.

## Chạy

```bash
# local trên fixture (cần Java 17): silver trước, rồi features
PYTHONPATH=.:libs uv run python -m jobs.batch_silver.job --start 2026-10-20 --end 2026-10-23 \
    --source-json tests/fixtures/bronze_ct_certs.jsonl --sink-path /tmp/silver_cert_domains
PYTHONPATH=.:libs uv run python -m jobs.batch_features.job --start 2026-10-22 --end 2026-10-22 \
    --source-parquet /tmp/silver_cert_domains --sink-path /tmp/domain_features
uv run pytest tests/batch_features
# kiểm với Iceberg thật (catalog Hadoop cục bộ), cần jar trong docker/spark/jars.txt:
ICEBERG_JAR=/đường/dẫn/iceberg-spark-runtime-3.5_2.12-1.10.1.jar uv run pytest tests/batch_features/test_iceberg_local.py
```

Trên cụm: `k8s/batch-features.yaml` (SparkApplication chạy một lần, driver 1g, 1 executor 1g; xem lệnh ở đầu file). Chạy từng lần một, xoá SparkApplication trước lần kế tiếp.
