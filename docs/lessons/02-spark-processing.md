# Lesson 2: Spark Processing

### Lesson 1: MERGE ghi đè làm mất dữ liệu, và code Python chạy được ở máy nhưng vỡ trên image
**Problem Description** – `batch_silver` gộp precert và cert cuối của cùng một chứng chỉ thành một dòng rồi `MERGE INTO silver.cert_domains`. Bản đầu đọc các dòng đã có trong silver lọc theo `cert_ts` của khoảng ngày chạy để hợp nhất. Khi cert cuối đến muộn hơn khoảng đó, dòng cũ không được đọc, nên `MERGE ... WHEN MATCHED THEN UPDATE SET *` thay dòng cũ bằng dòng mới thiếu thông tin (`cert_sha256s`, cờ `has_precert`, `cert_ts`). Một lỗi khác chỉ lộ khi chạy trên cụm: code dùng `from datetime import UTC` (Python 3.11) nhưng image Spark chạy Python 3.10, nên job sẽ vỡ ngay lúc import.

**Approaches Tried** – (1) Lọc dòng cũ theo ngày cho nhanh: sai, vì khoá của MERGE không có ngày. (2) Hợp nhất trong job rồi ghi: đúng nhưng phải đọc dòng cũ theo khoá. (3) Với Python: chạy test bằng Python 3.11 trên máy nên không thấy lỗi; đọc `docker/spark/Dockerfile` mới thấy bản Python của image.

**Final Solution** – `compute_updates` semi-join bảng silver đầy đủ theo khoá `(cert_key, fqdn)` (không lọc ngày) rồi `regroup` (OR các cờ, hợp tập sha, `cert_ts` nhỏ nhất, `last_seen_ts` lớn nhất); MERGE đúng khoá hạt của contract. Có test hồi quy mô phỏng `run_iceberg` qua nhiều ngày; khi cố ý đưa lại bộ lọc cũ thì 4 test hỏng. Thay `datetime.UTC` bằng `timezone.utc`. Thêm test với catalog Iceberg thật cục bộ (Hadoop catalog, đúng jar của image) chạy từng ngày, chạy lại và chia theo giờ đều ra cùng bảng.

**Key Takeaways** – Với MERGE, phần đọc dòng cũ phải bám đúng khoá của MERGE, không bám cột partition. Test logic bằng DataFrame thôi chưa đủ: phải mô phỏng cả đường ghi. Phiên bản Python của image là một phần của hợp đồng; đối chiếu với image trước khi dùng cú pháp mới.

### Lesson 2: UDF Python cần cả code lẫn danh mục chạy được ở executor
**Problem Description** – Đặc trưng từ vựng và thương hiệu dùng `scamradar_core` (cùng hàm với speed layer) qua UDF Python. Trong test cục bộ, worker Python báo `ModuleNotFoundError: scamradar_core` vì pytest chỉ thêm đường dẫn cho driver. Trên cụm, UDF còn cần đọc `brands.yaml` ở mỗi executor.

**Approaches Tried** – Truyền danh mục qua closure của UDF: khó với danh mục lớn và buộc nạp lại mỗi lần. Nạp một lần mỗi tiến trình worker bằng `lru_cache` trong hàm được UDF gọi.

**Final Solution** – `jobs/batch_features/analyze.py` nạp danh mục một lần mỗi worker (`lru_cache`), UDF import trễ bên trong hàm; test đặt `PYTHONPATH` (gốc repo và `libs`) trước khi tạo SparkSession; image đã đặt `PYTHONPATH=/opt/app:/opt/app/libs` và có sẵn `data/reference/brands.yaml`. UDF chạy một lần cho mỗi domain gốc trong ngày thay vì mỗi chứng chỉ (282.254 lần trong lần chạy trên cụm), và giới hạn 50 subdomain mỗi domain để chi phí có cận trên.

**Key Takeaways** – UDF Python là ranh giới nơi lỗi môi trường mới lộ ra; kiểm `PYTHONPATH` của worker, không chỉ của driver. Giảm số lần gọi UDF (gom về domain trước) có lợi hơn tối ưu bên trong UDF.
