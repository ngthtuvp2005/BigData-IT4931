# Báo cáo dữ liệu và chất lượng dữ liệu

## 1. Phạm vi dữ liệu
- **Nguồn:** GH Archive (`https://data.gharchive.org/YYYY-MM-DD-H.json.gz`), tải trực tiếp các file nén theo giờ bằng `ingestion/download_gharchive.py`.
- **Thời gian:** `2025-01-01` đến `2025-01-15` (15 ngày liên tục, 360 file giờ).
  - Dữ liệu GH Archive trong giai đoạn này đạt trung bình 2.04 GiB file nén và 5.02 triệu sự kiện mỗi ngày (thấp nhất ngày `2025-01-01` với 3,909,993 sự kiện; cao nhất ngày `2025-01-11` với 5,762,897 sự kiện). Chọn 15 ngày liên tục đạt 30.56 GiB nén và 75.37 triệu sự kiện, phù hợp dung lượng ổ đĩa cục bộ và vẫn giữ đủ 2 tuần liên tiếp (gồm ngày lễ, ngày thường và cuối tuần) để phân tích biến động theo thời gian.
- **Tầng Raw (MinIO `gharchive-raw`):**
  - 360/360 file `.json.gz`, không thiếu file nào.
  - Tổng dung lượng: 30.557 GiB (thấp nhất ngày `2025-01-01` là 1.51 GiB, các ngày thường dao động 2.1-2.4 GiB).
- **Tầng Curated (MinIO `gharchive-warehouse`, Iceberg/Parquet nén Snappy):**
  - Tổng số bản ghi trong `events_core`: 75,367,614 sự kiện trên 6,034,522 `repo_id` duy nhất (6,112,831 cặp `(repo_id, repo_name)` do 78,309 trường hợp đổi tên hoặc chuyển tổ chức trong 15 ngày).
  - Dung lượng `events_core`: 2.75 GiB Parquet (`2,949,167,812` bytes, 23 file; tương đương 2.95 GB theo hệ thập phân) - giảm 91.0% (11.1 lần) so với tầng raw `.json.gz`.
  - Tổng dung lượng cả 4 bảng trên đĩa MinIO: 4.10 GB (`events_core` 2.94 GB, `push_events` 1.04 GB, `pr_events` 0.10 GB, `issue_events` 0.02 GB; tương đương 3.82 GiB) - giảm 87.5% (8.0 lần theo GiB; 7.5 lần nếu so trực tiếp số đo GB/GiB) do lược bỏ các URL/text dài trong `payload` và lưu theo cột.

## 2. Kết quả kiểm tra chất lượng

| Hạng mục | Kết quả đo | Cách xử lý |
|---|---|---|
| Toàn vẹn file nén gzip | 360/360 hợp lệ | Script tải kiểm tra header gzip (`0x1f 0x8b`) trước khi đẩy lên MinIO và tự thử lại khi lỗi mạng. |
| Trùng lặp khi chạy lại | 24/24 file ngày 01/01 được bỏ qua khi tải dải 15 ngày | Downloader kiểm tra `head_object` trên MinIO trước khi tải; Spark ghi đè theo `event_date` bằng `overwritePartitions()`. |
| Dòng JSON hỏng (`_corrupt_record`) | 0 dòng lỗi trên 75.37 triệu bản ghi | Đọc ở chế độ `PERMISSIVE`, tách bản ghi lỗi ra đếm và loại trước khi ghi. |
| Thiếu trường bắt buộc (`id`, `type`, `created_at`) | 0 bản ghi thiếu | Lọc `IS NOT NULL` và kiểm tra chuyển đổi `TIMESTAMP` hợp lệ. |
| Trường `org` bị `NULL` | 84.27% (đo trên mẫu 1 giờ `2025-01-01-12.json.gz`) | Do repo cá nhân không thuộc tổ chức; giữ nguyên `NULL`. |
| Skew do bot/tự động hóa | Repo nhiều nhất (`frdpzk2/ppub`) có 479,024 sự kiện, gấp 159,675 lần trung vị (3 sự kiện) | Giữ nguyên ở tầng dữ liệu để phản ánh đúng dữ liệu gốc; lọc `WatchEvent`/`ForkEvent` ở tầng truy vấn khi tính chỉ số cộng đồng CHI. |

## 3. Ghi nhận bất thường lưu lượng ngày `2025-01-11`

Trong 15 ngày dữ liệu, Thứ Bảy `2025-01-11` đạt đỉnh **5,762,897 sự kiện** dù là ngày cuối tuần, cao hơn rõ rệt so với Thứ Bảy tuần trước `2025-01-04` (**4,185,463 sự kiện**) trong khi số repo hoạt động vẫn ở mức cuối tuần (~699 nghìn so với 917–950 nghìn ngày thường). Kết quả truy vấn đối chiếu hai ngày trên bảng `events_core` cho thấy:

- **Tăng cục bộ ở `PushEvent`:** `PushEvent` tăng **+1,608,714** sự kiện (từ 2.94 triệu ngày `04/01` lên 4.54 triệu ngày `11/01`), trong khi 14 loại sự kiện còn lại gần như giữ nguyên.
- **Nguồn phát sinh:** Riêng tài khoản `github-actions[bot]` tạo **2,622,145** `PushEvent` (chiếm **57.7%** tổng `PushEvent` ngày `11/01`).
- **Cụm repo gây đột biến:** Top 10 repo có nhiều sự kiện nhất ngày `11/01` đều thuộc nhóm repo tự sinh tên (`gouldstefan/*`, `haydenta1999/*`, `asatyrdia/*`, mỗi repo khoảng 68k–82k lượt Push), chạy bùng phát từ **04:00 đến 21:00 UTC** rồi dừng đột ngột lúc **22:00 UTC**.
- **Kết luận xử lý:** Hiện tượng ngày `11/01` là một đợt bùng phát bot/CI cục bộ chứ không phải quy luật tăng hoạt động cuối tuần; dữ liệu vẫn được giữ nguyên ở tầng Silver để bảo toàn tính trung thực của GH Archive và được ghi chú riêng khi diễn giải xu hướng ngày.

## 4. Giờ dữ liệu thiếu từ nguồn ngày `2025-01-07`

Tệp gốc `2025-01-07-15.json.gz` trên GH Archive chỉ 26 MB và `2025-01-07-14.json.gz` chỉ 76 MB, trong khi cùng giờ ngày `08/01` và `14/01` đều khoảng 138-142 MB. Tệp vẫn hợp lệ nên được giữ nguyên, nhưng ô Thứ Ba 14:00-15:00 UTC trên heatmap thấp bất thường là do nguồn dữ liệu, không phải do hoạt động giảm.
