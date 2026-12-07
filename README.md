# BigData-IT4931

Bài tập lớn môn Lưu trữ và xử lý dữ liệu lớn (IT4931) - Nhóm 3.

**Đề tài 3:** Mining the Global Open-Source Software Ecosystem

## Thành viên
| Họ tên | MSSV |
|---|---|
| Hoàng Minh Khôi | 20230042 |
| Nguyễn Thanh Tú | 20230075 |
| Đinh Việt Hùng | 20230033 |

## Cấu trúc thư mục
- `docs/` - tài liệu: [đề bài](docs/project-brief.md), [kiến trúc](docs/architecture.md), [event schema](docs/event-schema.md), [đặc tả biến đổi](docs/transformation-spec.md), [chất lượng dữ liệu](docs/data-quality.md), [hướng dẫn cài đặt](docs/setup.md)
- `infra/` - cấu hình triển khai Kubernetes
- `ingestion/` - tải dữ liệu GH Archive
- `spark/` - job Spark xử lý dữ liệu
- `sql/` - định nghĩa bảng và truy vấn phân tích (Trino)
- `dashboard/` - dashboard
- `experiments/` - script, log và kết quả thí nghiệm
- `reports/` - báo cáo cuối kỳ, slide
