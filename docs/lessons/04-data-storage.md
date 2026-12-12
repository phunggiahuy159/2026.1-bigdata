# Lesson 4: Data Storage

### Lesson 1: Chọn cách ghi Iceberg theo cách bảng được partition
**Problem Description** – Mười bảng Iceberg của nhóm có ba kiểu layout khác nhau: partition theo ngày, theo ngày kèm bucket, và chỉ theo bucket. Một cách ghi chung (`overwritePartitions`) sẽ làm mất dữ liệu ở kiểu thứ ba: partition chỉ theo `bucket(32, registered_domain)` chứa cả mọi ngày, nên ghi đè một bucket xoá dữ liệu của các ngày khác.

**Approaches Tried** – Ghi đè theo partition cho mọi bảng: đơn giản nhưng sai với bảng bucket-only. `MERGE INTO` cho mọi bảng: đúng nhưng chậm và thừa với bảng mà hạt không vượt khỏi một ngày.

**Final Solution** – Quy tắc ghi trong `contracts/iceberg/README.md`: bảng partition theo ngày và hạt nằm trong ngày (`silver.domain_features`, `gold.brand_daily`, `gold.vn_daily`, `gold.campaigns`) ghi bằng `overwritePartitions()`; bảng chỉ bucket (`gold.domain_history`, `silver.enrichment`, `silver.labels`) và `silver.cert_domains` ghi bằng `MERGE INTO` theo khoá hạt. Cộng dồn của `gold.domain_history` tính từ các ngày **trước** ngày chạy trong bảng, nên chạy lại cùng ngày không cộng dồn hai lần (có test). Test với catalog Iceberg cục bộ xác nhận: chạy lại một ngày không nhân đôi dòng và ngày khác không đổi.

**Key Takeaways** – Cách ghi an toàn là thuộc tính của layout bảng, nên ghi nó vào contract cạnh DDL. Hạt của bảng quyết định chọn MERGE hay overwrite. Cộng dồn nên tính từ dữ liệu quá khứ, không từ chính dòng đang ghi.

### Lesson 2: DDL nhúng trong job và so với contract bằng test
**Problem Description** – Image Spark không kèm thư mục `contracts/`, nhưng job phải tạo bảng nếu chưa có theo đúng contract; hai bản DDL (contract và code) dễ lệch nhau.

**Approaches Tried** – Đọc file contract lúc chạy: không có file trong image. Sửa image để chép `contracts/`: file của P1, và tăng phạm vi thay đổi.

**Final Solution** – Mỗi job nhúng nguyên văn câu `CREATE TABLE` (`ddl.py`, `ddl_gold.py`) và một test so từng câu với `contracts/iceberg/*.sql` (bỏ chú thích đầu file, gộp khoảng trắng). Cột mới của `silver.domain_features` thêm theo kiểu tương thích ngược (chỉ thêm cột, ghi trong README), và test khẳng định tên cột, thứ tự và kiểu của đầu ra khớp contract.

**Key Takeaways** – Khi hai nguồn sự thật không tránh được, thêm test buộc chúng bằng nhau. Chỉ thêm cột là cách đổi contract rẻ nhất cho người đọc.
