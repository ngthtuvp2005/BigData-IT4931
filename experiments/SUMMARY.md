# Kết quả thí nghiệm hệ thống

Các thí nghiệm được chạy trên cụm Kubernetes `kind` 2 node (máy host 20 luồng CPU, 16 GB RAM; WSL 2 cấp 11 GB RAM / 12 CPU) với tập dữ liệu 15 ngày GH Archive (75,367,614 sự kiện, 30.557 GiB raw `.json.gz`). Mỗi phép đo chạy lặp 3 lần để lấy trung vị (P50), khoảng `[min, max]`, tính thêm `worker-seconds` và đối chiếu kết quả đầu ra để đảm bảo không sai lệch.

## 1. Raw JSON vs Iceberg/Parquet (`experiments/json-vs-parquet/`)

Đo tốc độ truy vấn trên 2 ngày (`2025-01-01` đến `2025-01-02`, 8,587,249 bản ghi; raw `.json.gz` = 3,453.8 MB / 48 file, Iceberg `events_core` = 321.8 MB / 2 file, chạy với 2 Spark worker):

| Chỉ số | Raw JSON (`.json.gz`) | Iceberg / Parquet (Snappy) | So sánh | Khớp kết quả |
|---|---:|---:|---:|---|
| Dung lượng 15 ngày (`events_core` / cả 4 bảng) | 30.56 GiB | 2.75 GiB (cả 4 bảng: 3.82 GiB / 4.10 GB) | Giảm 11.1x (8.0x cả 4 bảng) | - |
| Q1 (`GROUP BY event_type`) - P50 | 55.35s `[49.64, 94.25]` | 4.45s `[4.25, 18.66]` | Nhanh hơn 12.45x | Khớp |
| Q1 - Thông lượng quét | 155,153 rows/s (62.4 MB/s) | 1,931,455 rows/s (72.4 MB/s*) | Cao hơn 12.45x | Khớp |
| Q2 (`COUNT(DISTINCT actor_id, repo_id)`) - P50 | 64.44s `[61.11, 66.09]` | 10.51s `[9.69, 12.85]` | Nhanh hơn 6.13x | Khớp (`8,587,249 / 842,119 / 1,225,065`) |
| Q2 - Thông lượng quét | 133,258 rows/s (53.6 MB/s) | 816,977 rows/s (30.6 MB/s*) | Cao hơn 6.13x | Khớp |

*Chú thích:* Với Iceberg/Parquet, tổng kích thước bảng 2 ngày chỉ 321.8 MB và Spark chỉ đọc đúng 1-3 cột cần dùng, nên tốc độ xử lý theo số bản ghi cao hơn nhiều lần trong khi lượng byte đọc từ đĩa nhỏ hơn hẳn so với raw `.json.gz` (phải giải nén toàn bộ và parse từng dòng JSON).

## 2. Partitioning (`experiments/partitioning/`)

So sánh trên cùng 6 ngày (`2025-01-01` đến `2025-01-06`) giữa Layout A (`event_date`) và Layout B (`event_date, event_type`):

| Chỉ số (6 ngày `01-01..01-06`) | Layout A (`event_date`) | Layout B (`event_date, event_type`) | Nhận xét |
|---|---:|---:|---|
| Tổng số file (trung bình/ngày) | 6 (1.0 file/ngày) | 90 (15.0 file/ngày) | Layout B nhiều file gấp 15 lần |
| Tổng dung lượng | 1,014.0 MB | 1,005.5 MB | Gần như nhau |
| Kích thước file `[min / max]` | 142.5 MB / 200.6 MB | 80 KB / 125.4 MB | Chênh lệch kích thước tới 1,604 lần |
| Số file nhỏ < 1 MB | 0 (0%) | 30 / 90 (33.3%) | Nhiều file nhỏ ở các event hiếm |
| Truy vấn lọc `PullRequestEvent` (P50) | 10.30s `[9.65, 16.40]` | 5.60s `[5.11, 5.90]` | Layout B nhanh hơn 1.84x nhờ bỏ qua các partition khác |
| Truy vấn quét cả bảng theo ngày (P50) | 9.82s `[9.39, 14.84]` | 11.08s `[10.97, 11.85]` | Layout B chậm hơn 12.8% do phải mở 90 file nhỏ |

Kết quả của cả hai truy vấn trên hai layout khớp nhau hoàn toàn (`PullRequestEvent`: 1,595,593 bản ghi trên 296,465 repo).

## 3. Data Scale (`experiments/data-scale/`)

Chạy truy vấn `GROUP BY repo_id` tính `COUNT(*)` và `COUNT(DISTINCT actor_id)`, lọc các repo có từ 50 sự kiện trở lên (2 worker):

| Mức dữ liệu | Số ngày | Số sự kiện | Số repo >= 50 sự kiện | P50 (s) | `[min, max]` (s) | Tỷ lệ dữ liệu / thời gian |
|---|---:|---:|---:|---:|---:|---|
| Nhỏ | 3 | 13,327,678 | 27,803 | 12.89s | `[10.01, 15.91]` | 1.00x / 1.00x |
| Trung bình | 9 | 42,928,508 | 94,164 | 15.70s | `[14.66, 16.90]` | 3.22x / 1.22x |
| Đầy đủ | 15 | 75,367,614 | 175,293 | 22.33s | `[21.47, 24.61]` | 5.65x / 1.73x |

Khi dữ liệu tăng 5.65 lần, thời gian chạy chỉ tăng 1.73 lần vì phần chi phí cố định (đọc metadata, khởi tạo stage) được trải đều trên lượng bản ghi lớn hơn.

## 4. Scale-out và Fault Tolerance (`experiments/scale-out/`, `experiments/fault-tolerance/`)

Chạy phép tổng hợp `GROUP BY repo_id, event_type` kèm `COUNT(DISTINCT actor_id)` trên toàn bộ 75,367,614 bản ghi (10,220,236 nhóm; tổng `uniq_actors` = 14,451,564):

| Cấu hình | Cores | P50 (s) | `[min, max]` (s) | Speedup | Worker-seconds | Khớp checksum |
|---|---:|---:|---:|---:|---:|---|
| 1 worker | 2 | 220.96s | `[168.89, 249.33]` | 1.00x | 220.96 | Đạt |
| 2 workers | 4 | 147.96s | `[93.74, 152.15]` | 1.49x | 295.92 (+33.9%) | Đạt |
| 4 workers | 8 | 99.00s | `[82.25, 138.74]` | 2.23x | 395.98 (+79.2%) | Đạt |
| 4 workers + xóa 1 pod ở giây 50 | 8->6->8 | 152.49s | - | - | 609.97 (+54.0% thời gian) | Đạt |

Nhận xét:
- Tăng từ 1 lên 4 worker giúp giảm 55.2% thời gian chạy (220.96s xuống 99.00s), speedup đạt 2.23x nhưng tổng tài nguyên tiêu thụ tăng lên 395.98 worker-seconds. Nguyên nhân là chi phí shuffle qua mạng cho hơn 10.2 triệu nhóm, phần xử lý tuần tự/đồng bộ giữa các stage, và tranh chấp CPU/ổ đĩa vì các container chạy chung trên 1 máy.
- Trong thí nghiệm gây lỗi ([fault_recovery.log](fault-tolerance/fault_recovery.log)): ở giây thứ 50 (`23:53:07 UTC`), xóa nóng pod `spark-worker-7688c76555-8r72m` bằng `kubectl delete pod --grace-period=0 --force`. Sau 1 giây (`23:53:08 UTC`), Spark báo `ERROR TaskSchedulerImpl: Lost executor 0 on 10.244.1.11: Worker shutting down`. Kubernetes tự tạo pod mới `spark-worker-7688c76555-vchzx` trong 6 giây; Spark phát hiện `Lost task 25.0 in stage 0.0`, tính lại các task bị mất và hoàn thành trong 152.49s (+54.0% so với lúc không lỗi) với checksum trùng khớp hoàn toàn.

## 5. Spark Execution Plan và Data Skew (`experiments/execution-plan/`)

Từ [physical_plan.txt](execution-plan/physical_plan.txt) và [skew_evidence.json](execution-plan/skew_evidence.json):
- `BatchScan iceberg.gharchive.events_core (1)` chỉ đọc 3/12 cột (`event_type`, `actor_id`, `repo_id`).
- Phần tốn chi phí nhất là 3 bước `Exchange` (shuffle):
  - `Exchange (4)`: `hashpartitioning(repo_id, event_type, actor_id, 200)` để khử trùng lặp cho `COUNT(DISTINCT actor_id)`.
  - `Exchange (7)`: `hashpartitioning(repo_id, event_type, 200)` để gom kết quả về từng cặp `(repo_id, event_type)`.
  - `Exchange (9)` + `Sort (10)`: `rangepartitioning(events DESC, 200)` để sắp xếp kết quả.
- Dữ liệu trên 6,112,831 repo bị lệch mạnh: trung vị chỉ có 3 sự kiện/repo (P90 = 15, P99 = 109), trong khi repo nhiều nhất (`frdpzk2/ppub`) có 479,024 sự kiện (gấp 159,675 lần trung vị). Top 10 repo (phần lớn là repo chạy bot tự động) tạo ra 2,369,194 sự kiện (chiếm 3.14% toàn bộ dữ liệu), gây lệch tải ở bước `Exchange (7)`.
