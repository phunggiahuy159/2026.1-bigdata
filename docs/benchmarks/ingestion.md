# Số đo thu thập dữ liệu (P2)

Mọi số đo ở đây lấy từ cụm kind `bigd` trên zenai-cpu1 (Wi-Fi), ngày 12/12/2026. Domain lấy từ luồng chứng chỉ chỉ được đếm và so khớp trong bộ nhớ, không mở hay fetch.

## Nguồn dữ liệu

CertStream.dev (`wss://api.certstream.dev/lite`) chạy được ở lần thử 24/10/2026 rồi trả `HTTP 401 missing_credentials` ngày 11/12 ("hosted API closes on December 13, 2026"). Từ đó collector đọc từ [certstream-server-rust](https://github.com/reloading01/certstream-server-rust) tự chạy trong cụm (`ingestion/k8s/certstream-server.yaml`), cùng định dạng lite nên `ct.raw` không đổi.

## Collector (lần chạy 60 giây trên CertStream.dev, 24/10/2026)

1 kết nối, ghi JSONL ra ngoài repo.

| Chỉ số | Giá trị |
| --- | --- |
| Chứng chỉ nhận | 22.114 (0 trùng sha256), 0 bản ghi DLQ |
| Tốc độ | khoảng 367 cert/giây trên 60 giây; khoảng 417 cert/giây trên 53 giây thực nhận |
| Kích thước JSONL | khoảng 1.457 byte/cert |
| Cert có tên `.vn` | 20 (0,09%), 17 tên `.vn` khác nhau |
| Khớp `ct.raw` | 19.974/22.114 ở lần đầu (precert có `ctlPoisonByte` kiểu boolean); sau sửa schema 22.114/22.114 |

## Collector trong cụm (certstream-server-rust, khoảng 3,5 phút)

| Chỉ số | Giá trị |
| --- | --- |
| Tốc độ vào `ct.raw` | khoảng 320 cert/giây (27.559 → 77.897 cert trong 157 giây), 0 DLQ, 0 lỗi sink |
| Dung lượng Kafka | 83.808 → 97.940 KB trong 157 giây: khoảng 287 byte/cert sau nén zstd, khoảng 90 KB/giây |
| Ngoại suy | trần 5,25 GiB của `ct.raw` (6 x (768 + 128) MiB) đầy sau khoảng 17 giờ; giữ 48 giờ cần khoảng 15 GB nên `retention.bytes` chạm trước `retention.ms` |
| CPU / RAM server | trung bình khoảng 7% của một lõi (đỉnh khoảng 23%), 25–38 MiB |
| CPU / RAM collector | khoảng 1–7% của một lõi, khoảng 37 MiB |
| Băng thông server | vào (từ các CT log) khoảng 2,05 MB/giây, khoảng 177 GB/ngày; ra tới collector khoảng 116 KB/giây (permessage-deflate) |
| Số bản ghi đọc / phát | khoảng 3 bản ghi đọc cho mỗi cert phát (1,24 triệu đọc, 407 nghìn phát): cùng cert nằm ở nhiều log, server khử trùng sau khi đã tải |
| Tỉ lệ tile theo nhà vận hành | Let's Encrypt 42%, Google 40%, Microsec 12%, Geomys 4%, IPng 1% |
| Kết nối lại | xoá pod server: collector nhận `1001 going away`, `ct_collector_reconnects_total` tăng, kết nối lại sau khoảng 20 giây |

Cách giảm băng thông (biến môi trường của server): `CERTSTREAM_CT_LOG_EXCLUDED_OPERATORS`, `CERTSTREAM_CT_LOG_EXCLUDED_LOGS`, `CERTSTREAM_CT_LOG_OPERATOR_RATE_LIMITS`, `CERTSTREAM_CT_LOG_MAX_CATCHUP_LAG_*`. Loại bớt nhà vận hành nhỏ tiết kiệm không đáng kể vì băng thông dồn vào Let's Encrypt và Google; cắt sâu hơn đồng nghĩa mất phủ sóng.

## stream_bronze trên cụm (12/12/2026)

SparkApplication `stream-bronze` (driver 768m, 1 executor 1536m + 512m overhead, trigger 30 giây, tối đa 20.000 offset mỗi batch), checkpoint `s3a://checkpoints/stream_bronze`. Executor 1g với 50.000 offset mỗi batch bị `OOMKilled` (exit 137) nên đã tăng bộ nhớ và giảm kích thước batch.

| Chỉ số | Giá trị |
| --- | --- |
| Bronze sau khoảng 437 nghìn dòng | 55,3 MB trong 19 file Parquet zstd: khoảng 126 byte/dòng (ước lượng ban đầu là 57 byte/cert nên thực tế gấp đôi vì `all_domains`, issuer, URL log và cột truy vết Kafka) |
| Ngoại suy theo 320 cert/giây | khoảng 40 KB/giây, khoảng 3,5 GB/ngày; giữ 3 ngày khoảng 10,4 GB |
| Bản ghi lỗi | ba batch đầu có 0,9–1,2% bản ghi vào `ct.dlq` (600, 232, 184 bản ghi) vì cert không có tên (CN/SAN rỗng, loại client auth/S/MIME); đã đổi: cert như vậy vào bronze với `all_domains` rỗng, chỉ phần tử null hoặc rỗng mới là lỗi. Sau đổi, các batch 7–27 đều `bad: 0` |
| Tốc độ đuổi backlog | khoảng 20.000 dòng mỗi 30 giây (khoảng 660 dòng/giây), nhanh hơn collector (khoảng 320/giây) nên hết backlog sau khoảng 20 phút |
| Kafka `ct.raw` | khoảng 314 MB trên đĩa sau 942 nghìn bản ghi (khoảng 330 byte/bản ghi gồm cả overhead segment) |
| Checkpoint trên MinIO | khoảng 15 MB sau 27 batch |

Giữ bronze nhỏ (đĩa máy chủ ít chỗ): `jobs/stream_bronze/maintenance.py` chạy hằng ngày 03:00 UTC bằng `ScheduledSparkApplication` (`make deploy-bronze-maintenance`): xoá partition ngày cũ hơn 3 ngày (xoá metadata cả partition), `rewrite_data_files` gộp file nhỏ, `expire_snapshots` giữ tối thiểu 50 snapshot (cần cho khoá chống ghi lặp của stream), `remove_orphan_files` cho file cũ hơn 1 ngày. Đã chạy thử trên bảng thật cả bốn bước thành công. Chạy tay: `spark-submit jobs/stream_bronze/maintenance.py --keep-days 3` (thêm `--report-only` để chỉ in dung lượng).

Đo dung lượng mỗi giờ: `make bronze-size` in một dòng `warehouse_kb`, `checkpoints_kb`, `kafka_kb` (đọc trực tiếp đĩa MinIO và Kafka); đặt crontab `0 * * * * make -C <repo> bronze-size >> ~/bigd/work/p2/bronze-size.log` (chưa cài, cần người dùng đồng ý). `maintenance.py` cũng in `BRONZE_SIZE files=… bytes=… rows=… snapshots=…` trước và sau khi dọn.

## Thu thập theo đợt và độ ổn định của driver (12/12/2026)

Thu thập chỉ chạy 01:00–07:00 giờ VN: CronJob `collect-on` / `collect-off` trong namespace `ingestion` (`ingestion/k8s/collect-schedule.yaml`, `make deploy-collect-schedule`) scale `certstream-server` và `collector` giữa 1 và 0. RBAC chỉ cho `get` và scale đúng hai Deployment; image `registry.k8s.io/kubectl` ghim digest; mỗi pod 16 MiB yêu cầu, giới hạn 64 MiB. Bật/tắt tay: `make collect-on`, `make collect-off`. Giảm thời gian chạy xuống 6 giờ/ngày giảm băng thông vào từ khoảng 177 GB xuống khoảng 44 GB/ngày (tính theo 2,05 MB/giây).

Driver `stream-bronze` bị `OOMKilled` (giới hạn 1 GiB) sau khoảng 15 phút và được chạy lại 23 lần; executor của lần chạy cũ để lại khoảng 25 pod `Completed`. Bộ nhớ cgroup của driver tăng từ 0,93 GB lên sát 1,07 GB. Sau khi (1) chỉ kiểm snapshot đã commit ở batch đầu của mỗi query thay vì quét `.snapshots` mỗi batch, (2) giới hạn trạng thái UI/progress giữ lại, (3) trigger 60 giây (ít snapshot hơn một nửa), bộ nhớ phẳng ở khoảng 0,82 GB và driver chạy liên tục hơn 37 phút. Tổng RAM không tăng.

## Enrichment (12/12/2026, chạy cục bộ, chưa deploy)

Bảng iptoasn `ip2asn-combined` bản 01/11/2026, 719.149 dòng (579.453 khoảng có ASN sau khi bỏ "Not routed"). Nạp mất 3,4 giây, RAM đỉnh 56 MB. Tra thật một domain của IANA (`example.com`) qua resolver hệ thống: 4 truy vấn (A, AAAA, NS, MX) trong 0,18 giây, ASN khớp Cloudflare cho cả IPv4 lẫn IPv6. Ở 20 truy vấn/giây, một lô 2.000 domain tối đa khoảng 400 giây, chưa tính lần nào lỗi sớm ở A (chỉ 1 truy vấn).

## Thí nghiệm exactly-once: kill driver `stream_bronze` (12/12/2026)

**Mục tiêu:** chứng minh không mất, không trùng khi driver chết giữa chừng. **Không đụng `bronze.ct_certs` thật:** ứng dụng thử `bronze-eos-test` (`jobs/stream_bronze/k8s/eos-test.yaml`) chạy cùng mã `job.py`, ghi vào bảng `bronze_test.ct_certs_eos` (cùng schema, `ensure_table` nhận tên bảng), checkpoint riêng `s3a://checkpoints/eos_test`. Driver 768m + 256m (1 GiB), 1 executor 1g + 384m, trigger 10 giây, tối đa 10.000 offset mỗi batch. Collector đang tắt nên `ct.raw` đứng yên.

**Quy trình:**
1. Chốt khoảng cố định: điểm cuối = offset mới nhất của 6 partition lúc bắt đầu (`kafka-get-offsets.sh --time -1`), điểm đầu = điểm cuối trừ 40.000 mỗi partition. Tổng 240.000 bản ghi (partition 0 từ 2.062.332 đến 2.102.332, các partition còn lại tương tự).
2. Áp `eos-test.yaml` với `STARTING_OFFSETS` là điểm đầu (thay `@STARTING@`).
3. `jobs/stream_bronze/eos_kill.sh` chờ driver chạy, rồi `kubectl delete pod --grace-period=0 --force` **ngay sau dòng log `SparkWrite: Committed in`** của lần commit Iceberg thứ N trong lượt chạy đó, tức vào cửa sổ giữa commit Iceberg và commit offset vào checkpoint, nơi dễ ghi trùng nhất. Operator chạy lại driver (`restartPolicy: Always`) từ cùng checkpoint. N lần lượt là 2, 3, 1, 2.
4. Khi driver cuối đọc hết, xoá ứng dụng thử rồi chạy `eos_check.py` (`k8s/eos-check.yaml`): so bảng với chính Kafka trong đúng khoảng offset (đọc batch bằng `startingOffsets` và `endingOffsets`).
5. Dọn: `eos_check.py --cleanup-only` (`DROP TABLE ... PURGE`, xoá checkpoint test), xoá các SparkApplication thử.

**Bốn lần kill, đều trúng cửa sổ:**

| Lần | Giờ UTC | Kill sau | Batch cuối đã in | Lượt chạy kế tiếp |
| --- | --- | --- | --- | --- |
| 1 | 16:13:03 | commit Iceberg thứ 2 | 0 | chạy lại batch 1, **bỏ qua** (đã có snapshot) |
| 2 | 16:14:23 | commit thứ 3 | 3 | chạy lại batch 4, bỏ qua |
| 3 | 16:15:28 | commit thứ 1 | 4 | chạy lại batch 5, bỏ qua |
| 4 | 16:16:48 | commit thứ 2 | 6 | chạy lại batch 7, bỏ qua |

Cả bốn lần batch đã commit vào Iceberg nhưng chưa kịp ghi vào checkpoint nên bị phát lại, và khoá `(job, query_id, batch_id)` nhận ra snapshot đã có (`skipped: 1`, log "bỏ qua batch"). Nếu không có khoá, mỗi lần sẽ ghi lại một batch (tối đa 10.000 dòng). Lần chạy cuối đọc hết đến batch 24 (batch cuối 96 dòng), 0 lỗi DLQ.

**Kết quả đối chiếu: PASS**

| Chỉ số | Bảng test | Kafka (khoảng offset) |
| --- | --- | --- |
| Số dòng | 240.000 | 240.000 |
| (partition, offset) khác nhau | 240.000 | 240.000 |
| sha256 khác nhau | 239.487 | 239.487 |
| sha256 thiếu / thừa so với Kafka | 0 / 0 | |
| Cặp (query_id, batch_id) commit hơn một lần | 0 | |
| Snapshot, `query_id` khác nhau | 25, 1 | |

Số sha256 khác nhau nhỏ hơn số dòng 513 vì cùng chứng chỉ xuất hiện nhiều lần trong `ct.raw` (collector chấp nhận trùng, bronze chỉ append); đó là trùng của nguồn, không phải do ghi lặp, vì số (partition, offset) khác nhau bằng đúng số dòng. Ghi chú: 1 `query_id` 5 lượt chạy suốt 5 lượt chạy nghĩa là checkpoint được giữ qua cả bốn lần kill.

**Dọn:** bảng `bronze_test.ct_certs_eos` đã `DROP ... PURGE` và checkpoint test đã xoá (lần đầu Lakekeeper từ chối PURGE nên `cleanup` có đường lùi sang `DROP` thường; lần chạy lại thì qua). Chưa kiểm được file dữ liệu test (khoảng vài chục MB) đã biến khỏi MinIO hay chưa, vì dung lượng warehouse vẫn tăng do các job khác đang ghi. Không còn pod hay SparkApplication thử.

**Giới hạn:** một lần chạy, 4 lần kill, 240 nghìn bản ghi, dữ liệu đứng yên; chưa thử kill executor, kill Kafka broker hay mất MinIO giữa chừng; chưa kill khi collector đang ghi. Trước đó, driver `stream-bronze` thật đã chạy 4 giờ 25 phút liền không chạy lại, nên chưa có số kill ngẫu nhiên trên bảng thật.

## Sự cố hai site và cấu hình chuyển node (19/12/2026)

Tối 19/12 cụm 3 VM chạy ở hai site; VM `serving` ở xa, nối qua relay Tailscale khoảng 25 KiB/s. Collector bị ghim cứng vào VM `serving` (`PIN_SERVING_POD`), còn `certstream-server` ở VM lưu trữ, nên toàn bộ luồng chứng chỉ (khoảng 90 KB/s sau nén ở mức 320 cert/giây) phải đi qua relay: `ct.raw` tụt từ 602 xuống 48 bản ghi/giây. Monitor đã `kubectl patch` tay cho collector sang VM lưu trữ (cạnh `certstream-server`); `ct.raw` hồi phục và xả backlog khoảng 1.977 bản ghi/giây. Reviewer độc lập cũng chỉ ra: mỗi pod 1 replica và bị ghim cứng nên VM chết thì pod không chuyển đi được.

Cấu hình đã sửa (chưa chạy lại trên cụm nhiều site, chưa có số đo sau sửa):
- `ingestion/k8s/collector.yaml`: bỏ `nodeSelector` vào `serving`; thêm `podAffinity` **preferred** (`topologyKey: kubernetes.io/hostname`, nhãn `app: certstream-server`) để collector ưu tiên cùng node với server, nhưng vẫn chạy được ở node khác. `deploy-collector` không còn `PIN_SERVING_POD`.
- `certstream-server` (profile lite, `NODE_PIN=on`): `CERTSTREAM_LITE_SED` đặt `nodeAffinity` preferred cho `bigd.role/storage` thay cho `nodeSelector` cứng.
- Cả hai pod có toleration `node.kubernetes.io/not-ready` và `unreachable` với `tolerationSeconds: 30` (mặc định 300 giây), để Deployment tạo pod mới ở node khác sau khoảng 30 giây khi VM chết. Trạng thái đọc log của server nằm ở `emptyDir` và đã được chấp nhận mất (`CERTSTREAM_CT_LOG_STATE_RECOVERY=fresh`), nên chuyển node không thêm rủi ro.
- Chưa kiểm: thời gian thật từ lúc VM chết đến lúc pod chạy lại (còn cộng thời gian kéo image và `Recreate`), và việc collector có tự đặt cạnh server khi cả hai cùng được lên lịch.
- Test: `tests/ingestion/test_failover.py`.

## Dung lượng lưu trữ (ước lượng 23/10/2026)

JSON thô khoảng 1.548 byte/cert (khoảng 49 GB/ngày); Parquet gọn khoảng 57 byte/cert (khoảng 1,8 GB/ngày). Số đo bronze thật ở mục trên.
