# batch_graph

Gom domain thành chiến dịch bằng GraphFrames: `silver.enrichment` (hoặc nguồn dự phòng từ `silver.domain_features`) -> `gold.campaigns` (DDL: `contracts/iceberg/gold.campaigns.sql`).

1. Cạnh (`transforms.py`): `infra_edges` nối domain với NS, IP (A và AAAA), ASN của bản tra cứu mới nhất; `token_edges` (dự phòng khi chưa có `silver.enrichment`) nối domain mạo danh cùng (brand, CA, ngày thấy đầu tiên).
2. `prune_edges`: bỏ nút hạ tầng chỉ có 1 domain (không nối được gì) và nút bậc quá `--max-degree` (mặc định 50: NS của nhà cung cấp lớn sẽ gộp mọi thứ thành một thành phần).
3. `components_and_rank`: `connectedComponents()` (cần checkpoint dir, mặc định `s3a://checkpoints/batch_graph`) và `pageRank`; nút hạ tầng có hạng cao nhất là `hub_node`.
4. `assemble_campaigns`: giữ thành phần có ít nhất 3 domain; `campaign_id` là 16 ký tự hex đầu của sha256 của domain nhỏ nhất, nên ổn định giữa các lần chạy.

Ghi bằng `overwritePartitions()` partition `run_date`. `report.py` in vài chiến dịch lớn nhất với domain đã vô hiệu hoá. Manifest chạy một lần: `k8s/batch-graph.yaml`.

Test: `GRAPHFRAMES_JARS=<graphframes-spark3_2.12-0.12.3.jar>,<graphframes-graphx-spark3_2.12-0.12.3.jar> uv run pytest tests/batch_graph` (không có biến thì các test cần GraphFrames được bỏ qua, phần dựng cạnh vẫn chạy).

Giới hạn: nguồn `token` chỉ là phương án tạm và thừa hưởng độ nhiễu của `match_brand`; `silver.enrichment` chưa có trên cụm lúc viết.
