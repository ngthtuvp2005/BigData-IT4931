# Tóm tắt đề tài 3 (IT4931)

## 1. Thông tin chung và điều kiện bắt buộc
- **Đề tài:** Mining the Global Open-Source Software Ecosystem (nhóm 3 sinh viên).
- **Câu hỏi đặt ra:** Xây dựng nền tảng dữ liệu phân tán để mô tả sự thay đổi của hệ sinh thái mã nguồn mở và phát hiện các repository hoặc cộng đồng có hoạt động tăng trưởng nhanh.
- **Nguồn dữ liệu:** File `.json.gz` theo giờ từ GH Archive (`https://www.gharchive.org/`). Bắt buộc tự tải và xử lý từ dữ liệu thô; chỉ truy vấn bản hosted có sẵn không đạt yêu cầu.
- **Quy mô dữ liệu:** Khuyến nghị chung 20-100 GB, riêng Đề tài 3 hướng tới 30-80 GB khi hạ tầng cho phép và hàng chục triệu sự kiện (nhóm thực hiện: 15 ngày liên tục `2025-01-01` đến `2025-01-15`, đạt 30.56 GiB nén và 75.37 triệu sự kiện).
- **Kiến trúc tham chiếu:** `GH Archive -> Ingestion -> MinIO/S3/HDFS -> Raw JSON -> Spark -> Iceberg/Parquet -> Trino -> Superset`.
- **Triển khai bắt buộc:** Chạy trên Kubernetes hoặc môi trường cloud; chỉ triển khai Docker Compose trên một máy không đạt yêu cầu.
- **Trọng tâm kỹ thuật:** Tập trung vào lưu trữ phân tán, xử lý dữ liệu lớn, khả năng mở rộng và chịu lỗi; ML/AI là phần mở rộng tùy chọn, không thay thế các mục tiêu hệ thống.

## 2. Yêu cầu tối thiểu
1. Script tải tự động các file theo giờ và lưu nguyên bản tầng raw.
2. Parse dữ liệu JSON lồng nhau, không đồng nhất và mô tả lại event schema.
3. Chuyển sang bảng Parquet/Iceberg, có cách tổ chức rõ ràng cho trường chung và trường riêng theo từng loại sự kiện.
4. Chạy tổng hợp phân tán và phục vụ truy vấn SQL trên hàng chục triệu sự kiện.
5. Dựng dashboard và thực hiện các thí nghiệm đánh giá hệ thống (định dạng lưu trữ, mở rộng, chịu lỗi).

## 3. Các phân tích bắt buộc (`sql/`)
1. Số lượng sự kiện theo loại và số repository hoạt động theo thời gian (`01_event_volume_and_active_repos.sql`).
2. Số contributor duy nhất, phân bố Push/Issue/PR/Fork và quỹ đạo tăng trưởng repo (`02_contributors_and_activity_patterns.sql`).
3. Mức độ tập trung contributor và mối quan hệ giữa Issue với Pull Request (`03_contributor_concentration_and_issue_pr.sql`).
4. Phân bố hoạt động theo thời gian và phát hiện các repo tăng trưởng nhanh bất thường (`04_temporal_and_fast_growing_repos.sql`).
5. Một chỉ số phát triển cộng đồng do nhóm tự xây dựng và diễn giải (`05_community_health_index.sql` - chỉ số CMHI).

## 4. Các thí nghiệm hệ thống (`experiments/`)
1. **Raw JSON vs Parquet/Iceberg:** so sánh dung lượng, thông lượng quét và độ trễ truy vấn, đối chiếu khớp kết quả.
2. **Data scale:** chạy truy vấn đại diện khi tăng lượng dữ liệu đầu vào (mốc tham chiếu `10M -> 50M -> 100M+` sự kiện khi hạ tầng cho phép; nhóm chạy `13.3M -> 42.9M -> 75.4M`).
3. **Partitioning:** so sánh tối thiểu 2 layout, phân tích cả lợi ích pruning lẫn rủi ro file nhỏ và lệch kích thước file.
4. **Scale-out và Fault recovery:** chạy phép tổng hợp nặng trên nhiều cấu hình worker (`1 -> 2 -> 4`), sau đó tắt nóng 1 worker giữa lúc chạy để kiểm tra phục hồi, tính lại task và độ khớp dữ liệu.
5. **Spark Execution Plan:** phân tích kế hoạch thực thi của ít nhất 1 truy vấn nặng để chỉ ra phần tốn chi phí nhất (shuffle, skew).

## 5. Sản phẩm và đầu ra của repo

| Hạng mục | Vị trí / Yêu cầu |
|---|---|
| Cấu hình triển khai Kubernetes | `infra/` |
| Script tải dữ liệu GH Archive | `ingestion/` |
| Job Spark ETL | `spark/` |
| Truy vấn phân tích Trino và kết quả | `sql/`, `sql/results/` |
| Sơ đồ và tài liệu kiến trúc | `docs/architecture.md` |
| Tài liệu event schema | `docs/event-schema.md` |
| Đặc tả biến đổi dữ liệu | `docs/transformation-spec.md` |
| Báo cáo dữ liệu và chất lượng dữ liệu | `docs/data-quality.md` |
| Hướng dẫn cài đặt tái lập được | `docs/setup.md` |
| Script, log và kết quả thí nghiệm | `experiments/` |
| Dashboard | `dashboard/` |
| Báo cáo cuối kỳ, slide và demo | `reports/` (demo end-to-end chạy thực tế, thuyết trình 15-20 phút) |

## 6. Trọng số đánh giá (Đề tài 3)

| Tiêu chí | Trọng số |
|---|---:|
| Kiến trúc kỹ thuật dữ liệu | 15% |
| Xử lý dữ liệu bán cấu trúc | 15% |
| Thiết kế lưu trữ và schema | 15% |
| Phân tích phân tán | 15% |
| Thí nghiệm định dạng lưu trữ | 15% |
| Khả năng mở rộng và chịu lỗi | 15% |
| Dashboard | 5% |
| Báo cáo, khả năng tái lập và thuyết trình | 5% |
