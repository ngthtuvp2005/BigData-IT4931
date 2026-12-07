# Đề tài 3 - Mining the Global Open-Source Software Ecosystem

Nguồn: `BDSP_6_Project_Topics_2026.pdf` (HUST SoICT, Big Data Storage and Processing). Nhóm 3 người, 12 tuần.

## 1. Tổng quan
- **Trọng tâm:** dữ liệu bán cấu trúc (JSON lồng nhau), thiết kế schema, lưu trữ cột (columnar), tổng hợp phân tán.
- **Mức độ:** Advanced.
- **Câu hỏi nghiệp vụ:** Làm sao một nền tảng dữ liệu mở rộng được có thể mô tả sự tiến hóa của hệ sinh thái mã nguồn mở và phát hiện repo/cộng đồng có hoạt động thay đổi nhanh?
- **Dữ liệu:** GH Archive, file thô `.json.gz` theo giờ. Phạm vi khuyến nghị 6-24 tháng, tốt nhất 30-80 GB. **Phải tự xử lý file thô**; chỉ truy vấn bản hosted sẵn là không đạt.

## 2. Yêu cầu chung cho mọi đề tài
- Hệ thống phân tán chạy end-to-end, không chỉ notebook/script/dashboard.
- Luồng: Data Sources → Ingestion → Distributed/Object Storage → Data Lake/Table Layer → Distributed Processing → Query/Serving → Dashboard.
- **Triển khai bằng Kubernetes hoặc cloud.** Chỉ Docker Compose trên một máy là không đạt.
- Phải có: ingestion tái lập được, lưu trữ/xử lý phân tán, truy vấn phân tích có ý nghĩa, dashboard, test mở rộng có số liệu, ít nhất một thí nghiệm gây lỗi/phục hồi.
- Dữ liệu sau xử lý khuyến nghị 20-100 GB.
- Machine learning là tùy chọn (stretch), không được thay thế mục tiêu lưu trữ/xử lý.
- Phải **biện luận** các quyết định kiến trúc; được thay công nghệ tương đương nếu có lý do kỹ thuật.

## 3. Yêu cầu tối thiểu (đề tài 3)
1. Downloader tự động, lưu nguyên các archive nén theo giờ.
2. Parse event JSON không đồng nhất/lồng nhau, tài liệu hóa event schema.
3. Chuyển sang bảng Parquet/Iceberg hiệu quả, có chiến lược cho trường chung và trường riêng theo loại event.
4. Tổng hợp phân tán và SQL serving trên hàng chục triệu event.
5. Dashboard, so sánh định dạng lưu trữ, test scale-out, test fault recovery.

**Kiến trúc tham chiếu:** GH Archive → Ingestion → MinIO/S3/HDFS → Raw JSON → Spark → Iceberg/Parquet → Trino → Superset.

**Baseline:** Raw GH Archive → Spark parsing → Parquet/Iceberg có partition → Trino → dashboard, hàng chục triệu event.

## 4. Phân tích bắt buộc
- Số event theo loại; repo hoạt động theo thời gian.
- Số contributor duy nhất; mẫu Push/Issue/PR/Fork; quỹ đạo tăng trưởng repo.
- Mức tập trung contributor; quan hệ issue-to-pull-request.
- Phân bố hoạt động theo thời gian; repo có hoạt động tăng nhanh bất thường.
- Ít nhất **một chỉ số phát triển cộng đồng do nhóm tự định nghĩa**: có động cơ rõ ràng, tính ở quy mô lớn, có diễn giải.

## 5. Thí nghiệm hệ thống
- **JSON thô vs Parquet/Iceberg:** dung lượng, thông lượng quét, độ trễ truy vấn.
- **Data scale:** một truy vấn đại diện trên 10M → 50M → 100M+ event.
- **Partitioning:** so sánh ít nhất 2 layout; bàn về lợi ích pruning và rủi ro small-file/mất cân bằng.
- **Scale-out và fault recovery:** chạy một phép tổng hợp nặng trên nhiều worker, rồi lặp lại khi tắt một worker.
- **Execution plan:** phân tích ít nhất một Spark plan, chỉ ra chi phí chính (shuffle, skew...).

## 6. Stretch goals (không bắt buộc)
Iceberg schema evolution; incremental/Kafka replay; approximate distinct count; aggregation chịu skew; compaction; phân tích đồ thị contributor-repository.

## 7. Sản phẩm nộp (deliverables)
Git repo; cấu hình triển khai; sơ đồ kiến trúc; báo cáo dữ liệu/chất lượng dữ liệu; hướng dẫn cài đặt tái lập; demo end-to-end; dashboard; log/kết quả thí nghiệm; báo cáo kỹ thuật cuối; thuyết trình 15-20 phút.
Riêng đề tài 3 thêm: **tài liệu event schema, đặc tả biến đổi raw → curated, kết quả hiệu năng JSON vs columnar, phân tích execution plan** của ít nhất một truy vấn nặng.

## 8. Tiêu chí chấm điểm (đề tài 3)
| Tiêu chí | Trọng số |
|---|---|
| Kiến trúc data engineering | 15% |
| Xử lý dữ liệu bán cấu trúc | 15% |
| Thiết kế lưu trữ và schema | 15% |
| Phân tích phân tán | 15% |
| Thí nghiệm định dạng lưu trữ | 15% |
| Khả năng mở rộng và chịu lỗi | 15% |
| Dashboard | 5% |
| Báo cáo, tái lập, thuyết trình | 5% |

## 9. Mốc 12 tuần
| Tuần | Mốc |
|---|---|
| W1 | Chốt đề tài, câu hỏi nghiệp vụ, khám phá dữ liệu |
| W2 | Thiết kế kiến trúc, mô hình dữ liệu, ước lượng dung lượng, kế hoạch thí nghiệm |
| W3-4 | Môi trường phân tán, pipeline ingestion, raw storage |
| W5 | Làm sạch dữ liệu, thiết kế schema, curated storage |
| W6-7 | Xử lý batch/stream phân tán |
| W8 | Truy vấn phân tích và serving layer |
| W9 | Dashboard và tích hợp end-to-end |
| W10 | Thí nghiệm khả năng mở rộng |
| W11 | Thí nghiệm chịu lỗi và hiệu năng |
| W12 | Phân tích cuối, báo cáo, demo tái lập, thuyết trình |

> File đề không nêu ngày nộp cụ thể, chỉ có mốc theo tuần. Cần hỏi giảng viên ngày bắt đầu (W1) và hạn từng mốc.

## 10. Nhận xét của giảng viên
Một dự án tốt phải cho thấy **vì sao** kiến trúc hoạt động như quan sát được khi tăng dữ liệu, tăng song song, đổi layout lưu trữ và khi có thành phần lỗi, không chỉ là hệ thống chạy được.
