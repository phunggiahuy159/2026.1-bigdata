# ScamRadar VN

**Real-time Detection of Phishing Websites Impersonating Vietnamese Brands**

Nhóm 19, môn IT4043E (Big Data Storage and Processing).

Báo cáo: [docs/report/ScamRadarVN-report.pdf](docs/report/ScamRadarVN-report.pdf), build từ nguồn LaTeX
`docs/report/latex` bằng `make report` (sửa nguồn thì build và chép lại file PDF).

Slide bảo vệ: [docs/slides/ScamRadarVN-slides.pdf](docs/slides/ScamRadarVN-slides.pdf), build từ nguồn LaTeX
`docs/slides/latex` bằng `make slides`.

## Kiến trúc

Hệ thống theo kiến trúc Lambda, phát hiện website lừa đảo mạo danh thương hiệu Việt từ Certificate Transparency:

- **Ingestion:** CertStream đẩy chứng chỉ mới vào Kafka.
- **Speed layer:** Spark Structured Streaming chấm điểm domain gần thời gian thực và phát cảnh báo.
- **Batch layer:** Spark batch xây dựng bảng Iceberg (bronze/silver/gold) trên MinIO, tính đặc trưng, đồ thị và mô hình để hiệu chỉnh điểm.
- **Serving:** MongoDB và Redis phục vụ tra cứu, giao diện Streamlit hiển thị cảnh báo.

Toàn bộ chạy trên cụm Kubernetes (kind) khi phát triển. Bản trình diễn chạy trên cụm k3s 3 VM: xem [docs/deploy/multinode.md](docs/deploy/multinode.md) (`make vm-deploy VM_PROFILE=lite`).
