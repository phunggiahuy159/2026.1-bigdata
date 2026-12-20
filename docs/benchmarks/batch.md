# Số đo batch layer (P4)

Ba phần: (A) chạy trên cụm kind `bigd` ngày 12/12/2026 với RAM nhỏ, (A2) chạy trên cụm 3 VM ngày 19/12/2026, (B) benchmark kỹ thuật tối ưu Spark trên dữ liệu tổng hợp, chạy cục bộ để không chiếm RAM của cụm. Domain trong tài liệu này luôn viết dạng vô hiệu hoá; không domain nào bị mở hay truy cập.

## A. Chạy trên cụm (12/12/2026, bronze thật từ 06:06 đến khoảng 06:36 UTC)

Mỗi job là một SparkApplication chạy một lần (`jobs/*/k8s/`): driver 1g, đúng 1 executor 1g, `spark.sql.shuffle.partitions=8`, chạy từng lần một. Script chạy canh RAM máy và sẵn sàng dừng job nếu `available` của `free` xuống dưới 8 GB; RAM thấp nhất quan sát được là **10,6 GB** (không lần nào chạm ngưỡng).

| Job | Phạm vi | Thời gian | Kết quả | RAM `available` thấp nhất |
| --- | --- | --- | --- | --- |
| batch_silver | 06:06–06:12 UTC (6 phút) | 192 giây (lần chạy đầu lỗi vì mất executor; chạy lại hoàn tất, và chạy lại lần nữa vẫn ra cùng số dòng) | 96.473 dòng `silver.cert_domains` | 12,4 GB |
| batch_silver | 06:12–06:18 | 177 giây | +136.167 dòng (tổng 232.640) | 10,9 GB |
| batch_silver | 06:18–06:36 (18 phút) | 248 giây | +396.080 dòng (tổng 628.720) | 10,6 GB |
| batch_features | ngày 2026-12-12 | 353 giây | 282.254 dòng `silver.domain_features` (một dòng mỗi domain gốc) | 11,9 GB |
| batch_gold | ngày 2026-12-12 | 71 giây | `gold.domain_history` 282.254 dòng, `gold.brand_daily` 83 dòng, `gold.vn_daily` 7 dòng | 13,2 GB |
| batch_graph | ngày 2026-12-12, nguồn `token` | 116 giây | 74 chiến dịch, tổng 773 domain, lớn nhất 41 domain | 12,7 GB |

Ghi chú:
- Bronze 12/12 chỉ có dữ liệu trong khoảng 30 phút đầu vì collector tắt theo lịch; `silver.enrichment` chưa tồn tại nên đồ thị dùng nguồn dự phòng `token` (nối domain mạo danh cùng thương hiệu, cùng CA, cùng ngày thấy đầu tiên), **chưa phải** liên kết theo NS/IP/ASN. Khi `silver.enrichment` có dữ liệu, job tự chuyển sang nguồn `enrichment` (`--source auto`).
- Executor 1g + overhead 512m bị `OOMKilled` (exit 137) ở cửa sổ 1 giờ, 30 phút, 9 phút và cả 6 phút (một lần 6 phút chạy xong, lần khác không); đặt overhead 1g (heap vẫn 1g) thì chạy được cửa sổ 6 và 18 phút. Chưa thử cửa sổ lớn hơn 18 phút. Chi tiết trong Lesson 6.
- Chưa đo trên cả một ngày bronze; với tốc độ trên (khoảng 800–1.600 dòng silver mỗi giây) một ngày đầy đủ cần chia thành nhiều lát cắt.

Ghi chú về pivot: từ nhánh `p4/gold-pivot`, `brand_pivot` chạy trong gold job thật (`jobs/batch_features/gold_job.py:64`) và ghi bảng `gold.brand_tld_pivot` (mỗi ngày một partition, một dòng mỗi thương hiệu, 11 cột TLD cố định + `tld_other`; giá trị pivot truyền sẵn nên không tốn job lấy distinct). Bảng này **chưa được chạy trên cụm**, nên các số của bảng trên (batch_gold 71 giây, số dòng) chưa gồm bước pivot và chưa có số đo riêng cho nó.

### Ví dụ chiến dịch (nguồn `token`, kiểm bằng `jobs/batch_graph/report.py`)

| campaign_id | Số domain | Thương hiệu | Nút trung tâm | Ví dụ domain (vô hiệu hoá) |
| --- | --- | --- | --- | --- |
| 4a8aabf72d88c9bf | 41 | namabank | tok:namabank\|Google Trust Services\|2026-12-12 | hxxps://arenamanager[.]com[.]tr, hxxps://atelierdesreves[.]net |
| adc204dbdc3dbf41 | 40 | timo | tok:timo\|Let's Encrypt\|2026-12-12 | hxxps://agentimo[.]com, hxxps://baltimoretitle[.]com |
| 0de9dbbbe6b03657 | 39 | lazada | tok:lazada\|Let's Encrypt\|2026-12-12 | hxxps://lazada-gov-se[.]com[.]ph, hxxps://lazada-ro[.]com[.]ph |

Nhận xét trung thực: chiến dịch `lazada` trông thật (cùng mẫu tên, cùng đuôi `.com.ph`). Hai chiến dịch đầu phần lớn là trùng khớp nhầm của bộ so khớp thương hiệu với từ khoá ngắn (`namabank`, `timo` nằm trong tên không liên quan như `behnamaboutalebi`, `baltimoretitle`); đây là độ nhiễu của `scamradar_core.match_brand` (P3), cần siết ở đó chứ không phải ở đồ thị. Nguồn `token` chỉ là phương án tạm.

## A2. Chạy trên cụm 3 VM (19/12/2026, một lần chạy)

Cụm k3s 3 VM với `PROFILE=lite`, buổi tối 19/12/2026 khi VM serving ở site khác (nối qua relay Tailscale). `stream_detect` được tạm dừng trước để nhường RAM của VM batch. Mỗi job là một SparkApplication chạy một lần cho ngày 2026-12-19: driver 1g và đúng 1 executor 1g, 1 core, cả hai trên VM batch. Đây là **một lần chạy**, không phải trung vị; RAM `available` không được ghi lại.

| Job | Phạm vi | Thời gian | Kết quả | RAM `available` thấp nhất |
| --- | --- | --- | --- | --- |
| batch_silver | ngày 2026-12-19 | 905 giây | 591.132 dòng `silver.cert_domains` (bronze khác phần A, xem ghi chú) | không ghi |
| batch_features | ngày 2026-12-19 | 1.816 giây | 281.868 dòng `silver.domain_features` | không ghi |
| batch_gold | ngày 2026-12-19 | 345 giây | `gold.domain_history` 281.868 dòng, `gold.brand_daily` 75 dòng, `gold.vn_daily` 7 dòng | không ghi |
| batch_graph | ngày 2026-12-19, nguồn `token` | 548 giây | 766 cạnh sau bước chuẩn bị, 72 dòng `gold.campaigns` | không ghi |
| batch_ml score | ngày 2026-12-19 | lỗi sau 2.313 giây | executor không tới được MongoDB trên VM serving ở site khác (`pymongo` `ServerSelectionTimeoutError`, *No route to host*): lỗi mạng lúc đó, không phải lỗi của job | không ghi |

Ghi chú:
- Bronze của lần này do `stream_bronze` ghi ngay trước đó. Manifest ghim driver `stream_bronze` vào VM serving (`PIN_STREAM` trong Makefile); lần này driver được đổi lúc deploy sang VM batch, driver và executor chạy khoảng 25 micro-batch (20.000 offset mỗi batch, trigger 60 giây), warehouse còn 63 MiB. Vì bronze khác ba lát cắt của phần A nên **không so sánh** thời gian `batch_silver` giữa hai phần.
- `batch_features`, `batch_gold`, `batch_graph` chậm khoảng 5 lần so với phần A (353, 71, 116 giây) với số dòng tương đương. Trong lúc chạy `batch_features`, executor ở 100% CPU với task 6–7 phút: bước này bị giới hạn bởi UDF Python trên một core, và CPU máy chủ của VM yếu hơn server. Chưa đo với nhiều executor (`SPARK_EXECUTORS`), nên không có số tăng tốc.

## B. Benchmark kỹ thuật tối ưu Spark (dữ liệu tổng hợp, chạy cục bộ)

Mã: `jobs/batch_maintenance/benchmark.py`. Chạy lại: `ICEBERG_JAR=<iceberg-spark-runtime-3.5_2.12-1.10.1.jar> PYTHONPATH=.:libs python -m jobs.batch_maintenance.benchmark --rows 3000000 --domains 600000 --out /tmp/bench.md`.

Lưu ý về cách đo (đã sửa nhiều lần trong lúc làm, xem Lesson 6): mỗi lần đo dựng lại DataFrame vì Spark dùng lại file shuffle của cùng một DataFrame giữa hai action (stage bị bỏ qua, thời gian nhỏ giả tạo); bản không cache được đo trước khi tạo cache vì Spark thay plan giống hệt bằng bản đã cache; shuffle bytes là tổng `shuffleWriteBytes` của các stage từ REST API của Spark UI.

Dữ liệu tổng hợp: 3,000,000 cert, 600,000 domain, 14 ngày; local[2], driver 2g, AQE tắt, shuffle.partitions=32, mỗi cấu hình 3 lần lấy trung vị (sau 1 lần khởi động).

### 1. Broadcast hash join so với sort-merge join

Bảng lớn 3,000,000 dòng join bảng nhỏ khoảng 4.000 dòng trên `registered_domain`, rồi `groupBy(brand_id).count()`. Đọc từ Parquet; tắt AQE và `autoBroadcastJoinThreshold` để plan chỉ đổi theo hint.

| Cấu hình | Trung vị (s) | Min–max (s) | Shuffle write (MB) |
| --- | --- | --- | --- |
| sort-merge join (hint merge) | 1.79 | 1.77–1.81 | 26.7 |
| broadcast hash join (broadcast) | 0.47 | 0.47–0.49 | 0.1 |

<details><summary>explain("formatted"): sort-merge join (hint merge)</summary>

```
== Physical Plan ==
* HashAggregate (20)
+- Exchange (19)
   +- * HashAggregate (18)
      +- * Project (17)
         +- * SortMergeJoin Inner (16)
            :- * Sort (5)
            :  +- Exchange (4)
            :     +- * Filter (3)
            :        +- * ColumnarToRow (2)
            :           +- Scan parquet  (1)
            +- * Sort (15)
               +- Exchange (14)
                  +- * Filter (13)
                     +- * GlobalLimit (12)
                        +- Exchange (11)
                           +- * LocalLimit (10)
                              +- * Project (9)
                                 +- * Filter (8)
                                    +- * ColumnarToRow (7)
                                       +- Scan parquet  (6)


(1) Scan parquet 
Output [1]: [registered_domain#178]
Batched: true
Location: InMemoryFileIndex [file:/tmp/bench-data-edy9430s/certs]
PushedFilters: [IsNotNull(registered_domain)]
ReadSchema: struct<registered_domain:string>

(2) ColumnarToRow [codegen id : 1]
Input [1]: [registered_domain#178]

(3) Filter [codegen id : 1]
Input [1]: [registered_domain#178]
Condition : isnotnull(registered_domain#178)

(4) Exchange
Input [1]: [registered_domain#178]
Arguments: hashpartitioning(registered_domain#178, 32), ENSURE_REQUIREMENTS, [plan_id=1303]
...
```

</details>

<details><summary>explain("formatted"): broadcast hash join (broadcast)</summary>

```
== Physical Plan ==
* HashAggregate (17)
+- Exchange (16)
   +- * HashAggregate (15)
      +- * Project (14)
         +- * BroadcastHashJoin Inner BuildRight (13)
            :- * Filter (3)
            :  +- * ColumnarToRow (2)
            :     +- Scan parquet  (1)
            +- BroadcastExchange (12)
               +- * Filter (11)
                  +- * GlobalLimit (10)
                     +- Exchange (9)
                        +- * LocalLimit (8)
                           +- * Project (7)
                              +- * Filter (6)
                                 +- * ColumnarToRow (5)
                                    +- Scan parquet  (4)


(1) Scan parquet 
Output [1]: [registered_domain#346]
Batched: true
Location: InMemoryFileIndex [file:/tmp/bench-data-edy9430s/certs]
PushedFilters: [IsNotNull(registered_domain)]
ReadSchema: struct<registered_domain:string>

(2) ColumnarToRow [codegen id : 3]
Input [1]: [registered_domain#346]

(3) Filter [codegen id : 3]
Input [1]: [registered_domain#346]
Condition : isnotnull(registered_domain#346)

(4) Scan parquet 
Output [3]: [registered_domain#354, brand_id#355, age_days#356]
Batched: true
Location: InMemoryFileIndex [file:/tmp/bench-data-edy9430s/dim]
PushedFilters: [IsNotNull(age_days), EqualTo(age_days,0)]
ReadSchema: struct<registered_domain:string,brand_id:string,age_days:int>
...
```

</details>

### 2. Bucketing

Hai bảng lớn join trên `registered_domain` (bảng dim có mỗi domain một dòng). Bảng bucket dùng `bucket(32, registered_domain)` như `silver.cert_domains` và `gold.domain_history`; bật `spark.sql.sources.v2.bucketing.enabled` và `spark.sql.iceberg.planning.preserve-data-grouping`.

| Cấu hình | Trung vị (s) | Min–max (s) | Shuffle write (MB) |
| --- | --- | --- | --- |
| không bucket (hai bảng Iceberg không partition) | 1.04 | 0.96–1.14 | 12.1 |
| bucket(32, registered_domain) cả hai bảng (storage-partitioned join) | 0.53 | 0.52–0.58 | 0.1 |

<details><summary>explain("formatted"): không bucket (hai bảng Iceberg không partition)</summary>

```
== Physical Plan ==
* HashAggregate (15)
+- Exchange (14)
   +- * HashAggregate (13)
      +- * Project (12)
         +- * SortMergeJoin Inner (11)
            :- * Sort (5)
            :  +- Exchange (4)
            :     +- * Filter (3)
            :        +- * ColumnarToRow (2)
            :           +- BatchScan local.bench.c_p (1)
            +- * Sort (10)
               +- Exchange (9)
                  +- * Filter (8)
                     +- * ColumnarToRow (7)
                        +- BatchScan local.bench.d_p (6)


(1) BatchScan local.bench.c_p
Output [1]: [registered_domain#622]
local.bench.c_p (branch=null) [filters=registered_domain IS NOT NULL, groupedBy=]

(2) ColumnarToRow [codegen id : 1]
Input [1]: [registered_domain#622]

(3) Filter [codegen id : 1]
Input [1]: [registered_domain#622]
Condition : isnotnull(registered_domain#622)

(4) Exchange
Input [1]: [registered_domain#622]
Arguments: hashpartitioning(registered_domain#622, 32), ENSURE_REQUIREMENTS, [plan_id=2542]

(5) Sort [codegen id : 2]
Input [1]: [registered_domain#622]
Arguments: [registered_domain#622 ASC NULLS FIRST], false, 0

(6) BatchScan local.bench.d_p
Output [2]: [registered_domain#630, brand_id#631]
local.bench.d_p (branch=null) [filters=registered_domain IS NOT NULL, groupedBy=]
...
```

</details>

<details><summary>explain("formatted"): bucket(32, registered_domain) cả hai bảng (storage-partitioned join)</summary>

```
== Physical Plan ==
* HashAggregate (11)
+- Exchange (10)
   +- * HashAggregate (9)
      +- * Project (8)
         +- * SortMergeJoin Inner (7)
            :- * Sort (3)
            :  +- * ColumnarToRow (2)
            :     +- BatchScan local.bench.c_b (1)
            +- * Sort (6)
               +- * ColumnarToRow (5)
                  +- BatchScan local.bench.d_b (4)


(1) BatchScan local.bench.c_b
Output [1]: [registered_domain#870]
local.bench.c_b (branch=null) [filters=registered_domain IS NOT NULL, groupedBy=registered_domain_bucket]

(2) ColumnarToRow [codegen id : 1]
Input [1]: [registered_domain#870]

(3) Sort [codegen id : 1]
Input [1]: [registered_domain#870]
Arguments: [registered_domain#870 ASC NULLS FIRST], false, 0

(4) BatchScan local.bench.d_b
Output [2]: [registered_domain#878, brand_id#879]
local.bench.d_b (branch=null) [filters=registered_domain IS NOT NULL, groupedBy=registered_domain_bucket]

(5) ColumnarToRow [codegen id : 2]
Input [2]: [registered_domain#878, brand_id#879]

(6) Sort [codegen id : 2]
Input [2]: [registered_domain#878, brand_id#879]
Arguments: [registered_domain#878 ASC NULLS FIRST], false, 0

(7) SortMergeJoin [codegen id : 3]
Left keys [1]: [registered_domain#870]
Right keys [1]: [registered_domain#878]
Join type: Inner
...
```

</details>

### 3. Partition pruning

Lọc một ngày trong 14 ngày bằng điều kiện trực tiếp trên `cert_ts` rồi `groupBy(issuer_o).count()`. Số file đọc: bảng days chỉ đọc file của partition ngày được chọn; bảng không partition sắp theo domain nên min/max của `cert_ts` không loại được file nào.

| Cấu hình | Trung vị (s) | Min–max (s) | Shuffle write (MB) |
| --- | --- | --- | --- |
| bảng không partition (đọc 32/32 file) | 0.16 | 0.15–0.17 | 0.0 |
| bảng days(cert_ts) (đọc 1/14 file) | 0.08 | 0.08–0.11 | 0.0 |

<details><summary>explain("formatted"): bảng không partition (đọc 32/32 file)</summary>

```
== Physical Plan ==
* HashAggregate (7)
+- Exchange (6)
   +- * HashAggregate (5)
      +- * Project (4)
         +- * Filter (3)
            +- * ColumnarToRow (2)
               +- BatchScan local.bench.p_none (1)


(1) BatchScan local.bench.p_none
Output [2]: [cert_ts#1148, issuer_o#1149]
local.bench.p_none (branch=null) [filters=cert_ts IS NOT NULL, cert_ts >= 1765584000000000, cert_ts < 1765670400000000, groupedBy=]

(2) ColumnarToRow [codegen id : 1]
Input [2]: [cert_ts#1148, issuer_o#1149]

(3) Filter [codegen id : 1]
Input [2]: [cert_ts#1148, issuer_o#1149]
Condition : ((isnotnull(cert_ts#1148) AND (cert_ts#1148 >= 2025-12-13 00:00:00)) AND (cert_ts#1148 < 2025-12-14 00:00:00))

(4) Project [codegen id : 1]
Output [1]: [issuer_o#1149]
Input [2]: [cert_ts#1148, issuer_o#1149]

(5) HashAggregate [codegen id : 1]
Input [1]: [issuer_o#1149]
Keys [1]: [issuer_o#1149]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#1303L]
Results [2]: [issuer_o#1149, count#1304L]

(6) Exchange
Input [2]: [issuer_o#1149, count#1304L]
Arguments: hashpartitioning(issuer_o#1149, 32), ENSURE_REQUIREMENTS, [plan_id=3208]

(7) HashAggregate [codegen id : 2]
Input [2]: [issuer_o#1149, count#1304L]
Keys [1]: [issuer_o#1149]
Functions [1]: [count(1)]
...
```

</details>

<details><summary>explain("formatted"): bảng days(cert_ts) (đọc 1/14 file)</summary>

```
== Physical Plan ==
* HashAggregate (6)
+- Exchange (5)
   +- * HashAggregate (4)
      +- * Project (3)
         +- * ColumnarToRow (2)
            +- BatchScan local.bench.p_days (1)


(1) BatchScan local.bench.p_days
Output [2]: [cert_ts#1279, issuer_o#1280]
local.bench.p_days (branch=null) [filters=cert_ts IS NOT NULL, cert_ts >= 1765584000000000, cert_ts < 1765670400000000, groupedBy=cert_ts_day]

(2) ColumnarToRow [codegen id : 1]
Input [2]: [cert_ts#1279, issuer_o#1280]

(3) Project [codegen id : 1]
Output [1]: [issuer_o#1280]
Input [2]: [cert_ts#1279, issuer_o#1280]

(4) HashAggregate [codegen id : 1]
Input [1]: [issuer_o#1280]
Keys [1]: [issuer_o#1280]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#1307L]
Results [2]: [issuer_o#1280, count#1308L]

(5) Exchange
Input [2]: [issuer_o#1280, count#1308L]
Arguments: hashpartitioning(issuer_o#1280, 32), ENSURE_REQUIREMENTS, [plan_id=3247]

(6) HashAggregate [codegen id : 2]
Input [2]: [issuer_o#1280, count#1308L]
Keys [1]: [issuer_o#1280]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#1297L]
Results [2]: [issuer_o#1280, count(1)#1297L AS count#1298L]


```

</details>

### 4. Caching

Một DataFrame đã join + `groupBy` (domain, CA) được dùng cho ba action liên tiếp, như bước tính đặc trưng dùng lại bảng đã gộp. Thời gian nạp cache (một lần) không tính trong bảng.

| Cấu hình | Trung vị (s) | Min–max (s) | Shuffle write (MB) |
| --- | --- | --- | --- |
| không cache (tính lại join + groupBy ở mỗi action) | 6.83 | 6.72–7.12 | 109.9 |
| cache() rồi dùng lại ba lần (đã nạp cache) | 0.54 | 0.52–0.55 | 0.0 |

<details><summary>explain("formatted"): không cache (tính lại join + groupBy ở mỗi action)</summary>

```
== Physical Plan ==
* HashAggregate (14)
+- * HashAggregate (13)
   +- * Project (12)
      +- * SortMergeJoin Inner (11)
         :- * Sort (5)
         :  +- Exchange (4)
         :     +- * Filter (3)
         :        +- * ColumnarToRow (2)
         :           +- Scan parquet  (1)
         +- * Sort (10)
            +- Exchange (9)
               +- * Filter (8)
                  +- * ColumnarToRow (7)
                     +- Scan parquet  (6)


(1) Scan parquet 
Output [3]: [registered_domain#1885, issuer_o#1887, san_count#1888]
Batched: true
Location: InMemoryFileIndex [file:/tmp/bench-data-edy9430s/certs]
PushedFilters: [IsNotNull(registered_domain)]
ReadSchema: struct<registered_domain:string,issuer_o:string,san_count:int>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [registered_domain#1885, issuer_o#1887, san_count#1888]

(3) Filter [codegen id : 1]
Input [3]: [registered_domain#1885, issuer_o#1887, san_count#1888]
Condition : isnotnull(registered_domain#1885)

(4) Exchange
Input [3]: [registered_domain#1885, issuer_o#1887, san_count#1888]
Arguments: hashpartitioning(registered_domain#1885, 32), ENSURE_REQUIREMENTS, [plan_id=5546]

(5) Sort [codegen id : 2]
Input [3]: [registered_domain#1885, issuer_o#1887, san_count#1888]
Arguments: [registered_domain#1885 ASC NULLS FIRST], false, 0

(6) Scan parquet 
...
```

</details>

<details><summary>explain("formatted"): cache() rồi dùng lại ba lần (đã nạp cache)</summary>

```
== Physical Plan ==
* HashAggregate (14)
+- * HashAggregate (13)
   +- * Project (12)
      +- * SortMergeJoin Inner (11)
         :- * Sort (5)
         :  +- Exchange (4)
         :     +- * Filter (3)
         :        +- * ColumnarToRow (2)
         :           +- Scan parquet  (1)
         +- * Sort (10)
            +- Exchange (9)
               +- * Filter (8)
                  +- * ColumnarToRow (7)
                     +- Scan parquet  (6)


(1) Scan parquet 
Output [3]: [registered_domain#1921, issuer_o#1923, san_count#1924]
Batched: true
Location: InMemoryFileIndex [file:/tmp/bench-data-edy9430s/certs]
PushedFilters: [IsNotNull(registered_domain)]
ReadSchema: struct<registered_domain:string,issuer_o:string,san_count:int>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [registered_domain#1921, issuer_o#1923, san_count#1924]

(3) Filter [codegen id : 1]
Input [3]: [registered_domain#1921, issuer_o#1923, san_count#1924]
Condition : isnotnull(registered_domain#1921)

(4) Exchange
Input [3]: [registered_domain#1921, issuer_o#1923, san_count#1924]
Arguments: hashpartitioning(registered_domain#1921, 32), ENSURE_REQUIREMENTS, [plan_id=5640]

(5) Sort [codegen id : 2]
Input [3]: [registered_domain#1921, issuer_o#1923, san_count#1924]
Arguments: [registered_domain#1921 ASC NULLS FIRST], false, 0

(6) Scan parquet 
...
```

</details>

## Kết luận ngắn

- **Broadcast so với sort-merge**: bảng nhỏ 4.000 dòng, broadcast nhanh hơn khoảng 3,8 lần (0,47 giây so với 1,79 giây) và gần như không shuffle (0,1 MB so với 26,7 MB). Không dùng broadcast cho bảng lớn (giới hạn bộ nhớ driver/executor 1g).
- **Bucketing**: join hai bảng Iceberg `bucket(32, registered_domain)` bỏ hẳn `Exchange` ở hai nhánh join (storage-partitioned join): 0,53 giây so với 1,04 giây, shuffle 0,1 MB so với 12,1 MB. Cùng bucket với `silver.cert_domains` và `gold.domain_history` nên join giữa hai bảng này hưởng lợi.
- **Partition pruning**: bảng `days(cert_ts)` đọc 1/14 file so với 32/32, nhanh hơn khoảng 2 lần (0,08 giây so với 0,16 giây) ở dữ liệu nhỏ; chênh lệch lớn hơn khi bảng lớn.
- **Caching**: dùng lại một kết quả join + groupBy cho ba action: 0,54 giây so với 6,83 giây (không cache, shuffle 109,9 MB tính lại ba lần). Cache chỉ đáng khi kết quả được dùng lại và vừa bộ nhớ.
- Giới hạn: dữ liệu tổng hợp 3 triệu dòng, `local[2]`, AQE tắt để plan cố định; số tuyệt đối trên cụm sẽ khác, xu hướng là điều đáng tin.
