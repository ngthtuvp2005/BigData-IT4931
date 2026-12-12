# Tóm tắt đề tài 3 (IT4931)

## 1. Thông tin chung
- **Đề tài:** Mining the Global Open-Source Software Ecosystem
- **Câu hỏi đặt ra:** Xây dựng nền tảng dữ liệu phân tán để mô tả sự thay đổi của hệ sinh thái mã nguồn mở và phát hiện các repository hoặc cộng đồng có hoạt động tăng trưởng nhanh.
- **Nguồn dữ liệu:** File `.json.gz` theo giờ từ GH Archive (`https://www.gharchive.org/`). Tự tải và xử lý từ dữ liệu thô, không dùng bản truy vấn sẵn trên dịch vụ hosted.
- **Kiến trúc tham chiếu:** `GH Archive -> Ingestion -> MinIO/S3/HDFS -> Raw JSON -> Spark -> Iceberg/Parquet -> Trino -> Superset`
- **Triển khai:** Sử dụng Kubernetes hoặc cloud (không chỉ dùng Docker Compose trên một máy).

## 2. Yêu cầu chính
1. Script tải tự động các file theo giờ và lưu nguyên bản tầng raw.
2. Parse dữ liệu JSON lồng nhau, không đồng nhất và mô tả lại event schema.
3. Chuyển sang bảng Parquet/Iceberg, có cách tổ chức rõ ràng cho trường chung và trường riêng theo từng loại sự kiện.
4. Chạy tổng hợp phân tán và phục vụ truy vấn SQL trên hàng chục triệu sự kiện.
5. Dựng dashboard và thực hiện các thí nghiệm đánh giá hệ thống.

## 3. Các phân tích cần có (`sql/`)
1. Số lượng sự kiện theo loại và số repository hoạt động theo thời gian (`01_event_volume_and_active_repos.sql`).
2. Số contributor duy nhất, phân bố Push/Issue/PR/Fork và quỹ đạo tăng trưởng repo (`02_contributors_and_activity_patterns.sql`).
3. Mức độ tập trung contributor và mối quan hệ giữa Issue với Pull Request (`03_contributor_concentration_and_issue_pr.sql`).
4. Phân bố hoạt động theo thời gian và phát hiện các repo tăng trưởng nhanh bất thường (`04_temporal_and_fast_growing_repos.sql`).
5. Một chỉ số phát triển cộng đồng do nhóm tự xây dựng và diễn giải (`05_community_health_index.sql` - chỉ số CMHI).

## 4. Các thí nghiệm hệ thống (`experiments/`)
1. **Raw JSON vs Parquet/Iceberg:** so sánh dung lượng, thông lượng quét và độ trễ truy vấn.
2. **Data scale:** đo thời gian truy vấn khi tăng lượng dữ liệu đầu vào.
3. **Partitioning:** so sánh tối thiểu 2 cách chia partition về hiệu quả pruning, số lượng file nhỏ và độ lệch kích thước file.
4. **Scale-out và Fault recovery:** chạy phép tổng hợp nặng với số worker khác nhau, sau đó tắt một worker giữa chừng để kiểm tra phục hồi và độ khớp kết quả.
5. **Spark Execution Plan:** phân tích kế hoạch thực thi của một truy vấn nặng để chỉ ra phần tốn chi phí nhất (shuffle, skew).

## 5. Sản phẩm của repo

| Hạng mục | Vị trí |
|---|---|
| Cấu hình triển khai Kubernetes | `infra/` |
| Script tải dữ liệu GH Archive | `ingestion/` |
| Job Spark ETL | `spark/` |
| Truy vấn phân tích Trino và kết quả | `sql/`, `sql/results/` |
| Sơ đồ và tài liệu kiến trúc | `docs/architecture.md` |
| Tài liệu event schema | `docs/event-schema.md` |
| Đặc tả biến đổi dữ liệu | `docs/transformation-spec.md` |
| Báo cáo dữ liệu và chất lượng dữ liệu | `docs/data-quality.md` |
| Hướng dẫn cài đặt | `docs/setup.md` |
| Script, log và kết quả thí nghiệm | `experiments/` |
| Dashboard | `dashboard/` |
| Báo cáo cuối kỳ và slide | `reports/` |
