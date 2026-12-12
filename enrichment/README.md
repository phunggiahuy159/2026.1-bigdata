# enrichment: DNS và ASN cho domain có cảnh báo

Job ngắn theo lô (`enrichment/job.py`, Spark chạy một driver): đọc `alerts.v1` trong `LOOKBACK_HOURS`, bỏ
domain đã làm giàu trong `TTL_HOURS` (đọc từ `silver.enrichment`), tra DNS rồi ASN, ghi `silver.enrichment`
bằng `MERGE INTO` theo `(registered_domain, lookup_ts)` nên chạy lại cùng lô không tạo dòng trùng. Mỗi lần
chạy tối đa `MAX_DOMAINS` domain. Biến môi trường: xem docstring của `job.py`.

## An toàn

- Chỉ gửi truy vấn DNS (A, AAAA, NS, MX) tới một resolver có IP cố định (`dnsclient.Resolver`); không HTTP,
  không kết nối tới domain hay IP trả về. IP chỉ được tra trong bảng ASN cục bộ.
- Giới hạn tốc độ (`DNS_QPS`, mặc định 20/giây), timeout 2 giây, thử lại 1 lần; A lỗi thì bỏ các truy vấn
  còn lại. Log luôn ghi domain dạng `abc[.]com`.
- Không thêm dependency: client DNS dùng stdlib (dnspython chỉ có trong image qua pymongo).

## Bảng ASN

iptoasn `ip2asn-combined`, tải một lần bằng `enrichment/download_asn.sh` và ghim ngày + sha256 trong
`asn-version.txt`; file nằm trong cache, không commit. Nạp khoảng 580 nghìn khoảng IP trong 3,4 giây,
RAM đỉnh khoảng 56 MB. IPv4 và IPv6 đều có `asn`, `asn_org`, `country`, theo thứ tự `a_records + aaaa_records`.

## Chưa làm / cần người khác

- Chưa deploy (chờ monitor). Image Spark chưa chép `enrichment/`: cần P1 thêm `COPY enrichment
  /opt/app/enrichment` vào `docker/spark/Dockerfile`, cộng nơi đặt file ASN (volume hoặc initContainer tải
  theo sha256) và manifest `ScheduledSparkApplication`.
- Đề xuất hợp đồng (tương thích ngược): thêm cột tuỳ chọn `mx_records ARRAY<STRING>` vào
  `contracts/iceberg/silver.enrichment.sql`. Job đã tra MX; `merge` chỉ ghi các cột bảng có nên bỏ
  `mx_records` cho tới khi hợp đồng đổi. Người đọc (P4, P5) không bị ảnh hưởng.
- Nguồn domain mới chỉ là `alerts.v1`; MongoDB `domains` chưa đọc.
