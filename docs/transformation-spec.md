# Đặc tả biến đổi dữ liệu Raw -> Curated

Job Spark (`spark/etl_gharchive.py`) đọc các file `.json.gz` từ bucket `gharchive-raw` trên MinIO, làm sạch và ghi sang các bảng Apache Iceberg (Parquet, nén Snappy) trong `gharchive-warehouse`.

## 1. Thiết kế các bảng Curated

Nhóm tách thành một bảng chung (`events_core`) chứa các trường có ở mọi sự kiện, và ba bảng riêng cho các loại sự kiện chính cần phân tích sâu (`PushEvent`, `PullRequestEvent`, `IssuesEvent`):

| Bảng (`iceberg.gharchive.*`) | Mục đích | Các cột chính | Partition |
|---|---|---|---|
| `events_core` | Truy vấn tổng quan, đếm contributor, hoạt động theo ngày và repo | `event_id`, `event_type`, `created_at`, `event_date`, `event_hour`, `actor_id`, `actor_login`, `repo_id`, `repo_name`, `org_id`, `org_login`, `is_public` | `event_date` |
| `push_events` | Thống kê số commit và nhánh push | `event_id`, `created_at`, `event_date`, `actor_id`, `repo_id`, `repo_name`, `push_id`, `commit_count`, `distinct_commit_count`, `ref` | `event_date` |
| `pr_events` | Thống kê mở/merge Pull Request và lượng thay đổi code | `event_id`, `created_at`, `event_date`, `actor_id`, `repo_id`, `repo_name`, `action`, `pr_number`, `merged`, `additions`, `deletions`, `changed_files` | `event_date` |
| `issue_events` | Thống kê mở/đóng Issue và so sánh với PR | `event_id`, `created_at`, `event_date`, `actor_id`, `repo_id`, `repo_name`, `action`, `issue_number`, `issue_state`, `comments_count` | `event_date` |
| `events_core_by_type` | Bảng đối chiếu cho thí nghiệm partitioning | Giống `events_core` | `(event_date, event_type)` |

Cách tách này giúp bảng `events_core` gọn nhẹ, không mang theo chuỗi JSON `payload` nặng khi chạy truy vấn tổng quan, đồng thời không sinh nhiều cột `NULL` như khi gộp tất cả vào một bảng rộng. Khi cần lấy thêm trường mới từ `payload`, chỉ cần cập nhật schema và chạy lại từ bucket raw.

## 2. Quy tắc xử lý trong Spark ETL
1. Khai báo tường minh `RAW_SCHEMA` và đọc với `mode="PERMISSIVE"`, `columnNameOfCorruptRecord="_corrupt_record"` để tách các dòng JSON lỗi ra đếm mà không làm dừng job.
2. Trong cùng một lượt đọc, trích xuất sẵn các trường cần thiết từ `payload` cho 3 loại event rồi bỏ chuỗi `payload` gốc trước khi lưu tạm ra đĩa (`persist(DISK_ONLY)`), giúp giảm bộ nhớ và chỉ phải giải nén `.json.gz` một lần cho mỗi ngày.
3. Lọc bỏ các bản ghi lỗi hoặc thiếu `id`, `type`, `created_at`.
4. Chuyển `created_at` sang kiểu `TIMESTAMP`, tách thêm `event_date` (`DATE`) và `event_hour` (`INT`, giờ UTC 0-23).
5. Ghi ra Iceberg bằng `overwritePartitions()` với `partitionOverwriteMode=dynamic` để chạy lại cùng một ngày không tạo bản ghi trùng.

## 3. Phân vùng lưu trữ
- Bảng chính (`events_core`) partition theo `event_date`. Trước khi ghi, `coalesce(4)` giảm số phần dữ liệu; sau đó Iceberg 1.6.1 (chế độ phân phối mặc định `hash` của bảng có partition) tự shuffle theo `event_date`, và bước này quyết định số file nên mỗi ngày chỉ sinh 1 đến vài file.
- Bảng đối chiếu (`events_core_by_type`) partition theo `(event_date, event_type)` giúp lọc nhanh hơn khi truy vấn đúng 1 loại sự kiện, nhưng tạo ra số file lớn hơn nhiều lần và kích thước file lệch mạnh giữa các loại event. Kết quả đo cụ thể xem tại `experiments/SUMMARY.md`.
