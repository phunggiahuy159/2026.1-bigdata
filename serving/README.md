# serving/

Ứng dụng Streamlit của ScamRadar VN. Đọc MongoDB database `scamradar` (collection `alerts`, `domains`, theo
`contracts/mongodb`, chỉ đọc) khi có biến môi trường `MONGODB_URI`; không có thì dùng dữ liệu mẫu tự soạn
(`app/sample_data/`). `SCAMRADAR_DATA=sample|mongo` ép chọn nguồn.

## Chạy cục bộ

```bash
uv sync --all-packages
uv run streamlit run serving/app/main.py                       # dữ liệu mẫu
MONGODB_URI=mongodb://... uv run streamlit run serving/app/main.py   # MongoDB
```

## Chạy trên cụm (namespace `serving`)

```bash
make -f serving/Makefile build-serving load-serving deploy-serving
kubectl port-forward -n serving svc/serving 8501:8501   # rồi mở http://localhost:8501
```

`deploy-serving` tạo Secret `serving` (`MONGODB_URI` của user `scamradar_app`, lấy từ Secret `data/mongodb-app`,
không ghi đè nếu đã có) rồi áp `serving/k8s/serving.yaml`: 1 replica, requests 50m CPU/128 MiB, limits 500m/384 MiB.
Tạo index theo contract (chạy lại được): `MONGODB_URI=... uv run python -m serving.app.mongo_indexes`.

## Trang

- **Feed cảnh báo**: tối đa 200 cảnh báo mới nhất, lọc theo điểm tối thiểu và thương hiệu.
- **Gộp điểm speed và batch**: mỗi domain một dòng với điểm speed, điểm batch, điểm hiệu lực (batch ghi đè) và chênh lệch.
- **Chiến dịch**: chiến dịch của lần chạy mới nhất (MongoDB `campaigns`, đồng bộ từ `gold.campaigns` bằng `batch_ml campaigns`); IP, nameserver, domain vô hiệu hoá.
- **Chi tiết cảnh báo**: chọn một trong 100 cảnh báo mới nhất; điểm cảnh báo, điểm hiệu lực của domain, lý do.
- **Chi tiết domain**: điểm hiệu lực (batch ghi đè speed khi có), lý do, enrichment, chiến dịch.
- **Domain .vn**: domain `.vn` nghi vấn theo điểm.

## Số liệu live (Redis)

Cuối trang Feed có mục "Live, 1 giờ qua (Redis)": top 10 domain từ `top:suspicious:1h` (đã vô hiệu hoá) và số chứng chỉ 60 phút qua theo thương hiệu (`MGET` `cnt:{brand}:{phút}`, khoá thiếu là 0), theo `contracts/redis`. `app/live.py` đọc từ biến môi trường `REDIS_URL` (Secret `serving`, khoá tuỳ chọn, timeout socket 1 giây); thiếu biến, Redis lỗi, hoặc chạy chế độ dữ liệu mẫu thì không chạm Redis và trang chỉ hiện một dòng mờ (hoặc không hiện gì). Secret `serving` đã tồn tại không được ghi đè: xoá `kubectl delete secret serving -n serving` rồi chạy lại `serving-secret` để có `REDIS_URL`.

## Quy ước hiển thị

Mọi domain đi qua `app/defang.py` trước khi hiển thị: `hxxps://abc[.]com`. Trang chỉ nhận dữ liệu từ
`app/views.py` (đã vô hiệu hoá) và hiển thị bằng bảng/văn bản thuần, không render link bấm được tới domain nghi vấn.

## Cấu trúc

| File | Vai trò |
| --- | --- |
| `app/defang.py` | vô hiệu hoá domain và URL |
| `app/data.py` | `Repository` (hiện là `SampleRepository`), điểm hiệu lực, hàm tiện ích |
| `app/live.py` | đọc Redis live (top domain, đếm theo thương hiệu), lỗi thì trả rỗng |
| `app/views.py` | dựng dữ liệu hiển thị cho từng trang |
| `app/pages.py`, `app/main.py` | các trang Streamlit và điểm vào |
| `app/mongo_indexes.py` | tạo index theo `contracts/mongodb/indexes.json` |
| `Dockerfile`, `k8s/`, `scripts/`, `Makefile` | image, Deployment/Service, Secret, mục tiêu build/load/deploy |

Lỗi kết nối chỉ hiện thông báo chung (không in chuỗi kết nối).
Test ở `tests/serving/` (dữ liệu mẫu được kiểm theo schema contract).
