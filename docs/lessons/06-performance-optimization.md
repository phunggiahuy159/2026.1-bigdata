# Lesson 6: Performance Optimization

### Lesson 1: Executor 1g bị OOMKilled dù mỗi lát cắt chỉ vài phút dữ liệu
**Problem Description** – Máy chủ dùng chung nên `batch_silver` chỉ được chạy với driver 1g và 1 executor 1g. Chạy silver cho 12/12 với `--hours` chia nhỏ vẫn bị `OOMKilled` (exit 137) ở cửa sổ 1 giờ, 9 phút, và thường cả 6 phút.

**Approaches Tried** – (1) Cửa sổ nhỏ hơn: không đổi, vì mỗi lát cắt vẫn đọc lùi `LOOKBACK_DAYS = 1` ngày bronze (nguyên nhân thật của bản đầu: lát cắt 1 giờ nặng bằng cả ngày). (2) Sửa: lát cắt theo giờ chỉ đọc đúng `[h0, h1)`, vì phần precert đã ghi ở lát trước được hợp nhất theo khoá nên không cần đọc lùi; thêm `--hours` số lẻ (`6-6.25`). Sau sửa, cửa sổ 6 phút chạy xong ở một số lần, còn cửa sổ 30 phút vẫn OOM (cửa sổ 9 phút bị OOM trước khi sửa). (3) Tăng `shuffle.partitions` lên 8 và 16: không đổi. (4) Tăng `memoryOverhead` của executor từ 512m lên 1g (heap vẫn 1g).

**Final Solution** – Đọc không lùi cho lát cắt theo giờ cộng `memoryOverhead` 1g cho executor. Kết quả trên cụm: cửa sổ 6 phút (+136.167 dòng) 177 giây, cửa sổ 18 phút (+396.080 dòng) 248 giây, RAM `available` của máy thấp nhất 10,6 GB. Lỗi OOMKilled là giới hạn của container (heap + overhead), không phải `OutOfMemoryError` của JVM; phần ngoài heap gồm worker Python của UDF, buffer Parquet/zstd và S3.

**Key Takeaways** – Khi chia nhỏ dữ liệu mà vẫn OOM, kiểm tra xem mỗi lát cắt có thực sự nhỏ không (ở đây là đọc lùi cả ngày). Với job có UDF Python, `memoryOverhead` quan trọng ngang `memory`. Chưa xác định chính xác thành phần nào dùng nhiều bộ nhớ ngoài heap nhất (không có metrics-server trên cụm để xem theo từng container); phần này mới là suy luận từ việc đổi overhead là đủ để chạy được, chưa được đo.

### Lesson 2: Đo benchmark Spark sao cho công bằng
**Problem Description** – Lần chạy benchmark đầu cho thời gian 0,05–0,14 giây cho mọi cấu hình trên 3 triệu dòng, không có shuffle nào được ghi, nên kết luận "broadcast = sort-merge = bucket" là sai.

**Approaches Tried** – Đo `df.collect()` nhiều lần trên cùng một DataFrame: Spark dùng lại file shuffle của lần chạy trước (stage bị bỏ qua), nên lần sau gần như tức thì. Dựng DataFrame mới mỗi lần, đọc từ Parquet đã ghi sẵn: số đo đúng. Với caching, bản "không cache" vẫn nhanh bất thường vì plan logic giống hệt bản đã `cache()` nên Spark tự dùng cache; đo bản không cache trước khi tạo cache. Shuffle bytes lấy từ REST API của UI nên cần chờ nửa giây để số đo stage cập nhật.

**Final Solution** – `jobs/batch_maintenance/benchmark.py`: dữ liệu tổng hợp 3 triệu dòng, `local[2]`, AQE tắt, mỗi cấu hình 3 lần lấy trung vị sau 1 lần khởi động, ghi `explain("formatted")`. Kết quả (`docs/benchmarks/batch.md`): broadcast 0,47 giây so với sort-merge 1,79 giây (shuffle 0,1 so với 26,7 MB); join bảng bucket 0,53 giây so với 1,04 giây (shuffle 0,1 so với 12,1 MB, plan không còn `Exchange` ở hai nhánh); partition pruning đọc 1/14 file, 0,08 giây so với 0,16 giây; cache 0,54 giây so với 6,83 giây cho ba action dùng lại.

**Key Takeaways** – Số đo quá đẹp hoặc quá đồng đều là dấu hiệu của lỗi phương pháp; kiểm tra plan và shuffle bytes trước khi tin. Spark tái sử dụng shuffle và cache ngầm, nên phải dựng lại DataFrame mỗi lần đo và đo bản không cache trước.
