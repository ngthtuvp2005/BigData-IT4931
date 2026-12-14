# Kết quả thí nghiệm hệ thống

Các thí nghiệm được chạy trên cụm Kubernetes `kind` 2 node (máy host 20 luồng CPU, 16 GB RAM; WSL 2 cấp 11 GB RAM / 12 CPU) với tập dữ liệu 15 ngày GH Archive (75,367,614 sự kiện trên 6,034,522 `repo_id` duy nhất, 30.557 GiB raw `.json.gz`).

Lưu ý về cấu hình executor theo từng đợt đo:
- **Đợt 1 (`batch1.log` — JSON vs Parquet, Partitioning, Data Scale):** chạy với 2 Spark worker, cấu hình executor `4 cores / 1500 MB` (mỗi phép đo chạy lặp 3 lần lấy P50 và `[min, max]`).
- **Đợt 2 (`scale_out.log`, `fault_recovery.log`, `execution-plan` — Scale-out, Fault Tolerance, Task Metrics):** chạy với worker `2 cores / 1200 MB` (`--executor-memory 1000m`, giới hạn pod `1900Mi`) để chạy ổn định khi mở rộng lên 4 worker mà không có lỗi `Lost executor`. Scale-out chạy **5 lượt** mỗi cấu hình (1 lượt warm-up loại khỏi thống kê + 4 lượt đo chính thức); Fault Tolerance chạy **3 lượt** độc lập (mỗi lượt chạy 1 lượt warm-up trước, sau đó xóa nóng 1 pod worker ở lượt đo warm đúng lúc stage shuffle đang `ACTIVE`).

## 1. Raw JSON vs Iceberg/Parquet (`experiments/json-vs-parquet/`)

Đo trên lát cắt 2 ngày (`2025-01-01` đến `2025-01-02`, 8,587,249 bản ghi; raw `.json.gz` = 3,453.8 MB / 48 file, Iceberg `events_core` = 321.8 MB / 2 file; 2 worker × `4 cores / 1500 MB`):

| Chỉ số | Raw JSON (`.json.gz`) | Iceberg / Parquet (Snappy) | So sánh | Khớp kết quả |
|---|---:|---:|---:|---|
| Dung lượng 15 ngày (`events_core` / cả 4 bảng) | 30.56 GiB | 2.75 GiB (cả 4 bảng: 3.82 GiB / 4.10 GB) | Giảm 11.1x (8.0x cả 4 bảng) | - |
| Q1 (`GROUP BY event_type`) - P50 | 55.35s `[49.64, 94.25]` | 4.45s `[4.25, 18.66]` | Nhanh hơn 12.45x | Khớp |
| Q1 - Thông lượng quét | 155,153 rows/s (62.4 MB/s) | 1,931,455 rows/s (72.4 MB/s*) | Cao hơn 12.45x | Khớp |
| Q2 (`COUNT(DISTINCT actor_id, repo_id)`) - P50 | 64.44s `[61.11, 66.09]` | 10.51s `[9.69, 12.85]` | Nhanh hơn 6.13x | Khớp (`8,587,249 / 842,119 / 1,225,065`) |
| Q2 - Thông lượng quét | 133,258 rows/s (53.6 MB/s) | 816,977 rows/s (30.6 MB/s*) | Cao hơn 6.13x | Khớp |

*Chú thích:* Với Iceberg/Parquet, tổng kích thước bảng 2 ngày chỉ 321.8 MB và Spark chỉ đọc đúng 1-3 cột cần dùng, nên tốc độ xử lý theo số bản ghi cao hơn nhiều lần trong khi lượng byte đọc từ đĩa nhỏ hơn hẳn so với raw `.json.gz`.

## 2. Partitioning (`experiments/partitioning/`)

So sánh trên cùng 6 ngày (`2025-01-01` đến `2025-01-06`, 2 worker × `4 cores / 1500 MB`) giữa Layout A (`event_date`) và Layout B (`event_date, event_type`):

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

Chạy truy vấn `GROUP BY repo_id` tính `COUNT(*)` và `COUNT(DISTINCT actor_id)`, lọc các repo có từ 50 sự kiện trở lên (2 worker × `4 cores / 1500 MB`):

| Mức dữ liệu | Số ngày | Số sự kiện | Số repo >= 50 sự kiện | P50 (s) | `[min, max]` (s) | Tỷ lệ dữ liệu / thời gian |
|---|---:|---:|---:|---:|---:|---|
| Nhỏ | 3 | 13,327,678 | 27,803 | 12.89s | `[10.01, 15.91]` | 1.00x / 1.00x |
| Trung bình | 9 | 42,928,508 | 94,164 | 15.70s | `[14.66, 16.90]` | 3.22x / 1.22x |
| Đầy đủ | 15 | 75,367,614 | 175,293 | 22.33s | `[21.47, 24.61]` | 5.65x / 1.73x |

Khi dữ liệu tăng 5.65 lần, thời gian chạy chỉ tăng 1.73 lần vì phần chi phí cố định (đọc metadata, khởi tạo stage) được trải đều trên lượng bản ghi lớn hơn.

## 4. Scale-out và Fault Tolerance (`experiments/scale-out/`, `experiments/fault-tolerance/`)

Chạy phép tổng hợp `GROUP BY repo_id, event_type` kèm `COUNT(DISTINCT actor_id)` trên toàn bộ 75,367,614 bản ghi (10,220,236 nhóm; tổng `uniq_actors` = 14,451,564; cấu hình worker `2 cores / 1000 MB` executor). Scale-out chạy **5 lượt** (bỏ lượt warm-up đầu, `0` lỗi `Lost executor` trên toàn bộ `scale_out.log`); Fault Tolerance chạy **3 lượt** warm (so sánh trực tiếp warm-vs-warm với P50 của 4 worker):

| Cấu hình | Cores | Warm-up (bỏ) | P50 warm (s) | `[min, max]` (s) | Speedup | Worker-seconds | Khớp checksum |
|---|---:|---:|---:|---:|---:|---:|---|
| 1 worker | 2 | 171.48s | 128.94s | `[124.28, 135.60]` | 1.00x | 128.94 | Đạt (4/4) |
| 2 workers | 4 | 124.10s | 75.28s | `[69.51, 77.93]` | 1.71x | 150.57 (+16.8%) | Đạt (4/4) |
| 4 workers | 8 | 101.81s | 53.19s | `[48.06, 57.40]` | 2.42x | 212.74 (+65.0%) | Đạt (4/4) |
| 4 workers + xóa 1 pod ở stage 12 shuffle (3 lượt) | 8->6->8 | 108.1-109.5s | 263.01s | `[260.93, 266.73]` | - | 1,052.03 (+394.5% thời gian) | Đạt (3/3) |

Nhận xét:
- Tăng từ 1 lên 2 worker đạt speedup **1.71x** (hiệu suất mở rộng 85.6%, `worker-seconds` chỉ tăng 16.8%). Tăng lên 4 worker rút ngắn **58.8%** thời gian chạy (128.94s xuống 53.19s, speedup **2.42x**) trong khi `worker-seconds` tăng 65.0% do chi phí shuffle qua mạng cho 10.22 triệu nhóm và tranh chấp CPU/I/O khi 4 container chạy chung trên 1 máy vật lý.
- Trong thí nghiệm chịu lỗi 3 lượt chạy bằng script [run_fault_tolerance.py](run_fault_tolerance.py) ([fault_recovery.log](fault-tolerance/fault_recovery.log), [results.json](fault-tolerance/results.json)): ở mỗi lượt, script chờ xong hẳn lượt warm-up (`[warmup 1/1]`), sau đó theo dõi Spark UI REST API (`port 4040`) và chỉ xóa nóng 1 pod `spark-worker` (`kubectl delete pod --grace-period=0 --force`) khi `stageId=12` đang chạy với `shuffleReadBytes > 0` (`30.5–67.3 MB`) và `activeTasks=8`. Kubernetes đưa pod thay thế lên `Ready` trong **3.09–5.21 giây**. Cả 3 lượt đều ghi nhận rõ `ERROR TaskSchedulerImpl: Lost executor` và `FetchFailedException` / `Lost task ... in stage 12.0`: vì cụm không bật External Shuffle Service, các executor còn lại phải chờ hết timeout fetch block shuffle từ pod đã mất (~150s) rồi `DAGScheduler` mới đánh dấu `stage 12.0 FAILED`, **chỉ tính lại 6–7 map task bị mất ở upstream (`stage 11.1`)** và **3–4 reduce task chưa xong ở `stage 12.1`**. Tổng thời gian P50 đạt **263.01s** (`[260.93, 266.73]`, +394.5% so với 53.19s không lỗi) với 3/3 checksum trùng khớp 100%.

## 5. Spark Execution Plan, Data Skew và Thống kê Task từng Stage (`experiments/execution-plan/`)

Từ [physical_plan.txt](execution-plan/physical_plan.txt) và [skew_evidence.json](execution-plan/skew_evidence.json) (đo bằng 2 worker × `2 cores / 1000 MB`, trích xuất trực tiếp `stage_task_metrics` từ Spark UI REST API):
- `BatchScan iceberg.gharchive.events_core (1)` chỉ đọc 3/12 cột (`event_type`, `actor_id`, `repo_id`).
- Kế hoạch thực thi gồm 3 bước `Exchange`: `Exchange (4)` (`hashpartitioning(repo_id, event_type, actor_id, 200)`), `Exchange (7)` (`hashpartitioning(repo_id, event_type, 200)`) và `Exchange (9)` + `Sort (10)` (`rangepartitioning(events DESC, 200)`).
- Dữ liệu gốc trên **6,034,522 `repo_id` duy nhất** (6,112,831 cặp `(repo_id, repo_name)` do 78,309 trường hợp đổi tên/chuyển tổ chức) có độ lệch rất mạnh: trung vị P50 = 3 sự kiện/repo (P90 = 16, P99 = 110), trong khi repo nóng nhất (`frdpzk2/ppub`) có **479,024** sự kiện (gấp 159,675 lần trung vị) và Top 10 repo chiếm 2,369,194 sự kiện (3.14%).
- Tuy nhiên, đo thời gian từng task thực tế từ Spark UI cho thấy **skew không gây nghẽn ở `Exchange (7)`** nhờ cơ chế gộp sơ bộ 2 cấp (`HashAggregate (3)/(5)/(6)`) kết hợp Adaptive Query Execution (AQE tự động gom 200 partition xuống 9 và 5 task):

| Stage | Nội dung chính | Số task | Shuffle Read / Write | Task P50 | Task Max | Tỷ lệ Max / P50 |
|---|---|---:|---|---:|---:|---:|
| Stage 0 | Scan Parquet (`606.2 MB`) + `HashAggregate (3)` | 30 | 0 / `529.2 MB` | 7.64s | 31.76s | **4.16x** |
| Stage 2 | Đọc `Exchange (4)` + `HashAggregate (5)/(6)` (AQE) | 9 | `529.2 MB` / `182.5 MB` | 13.64s | 21.92s | **1.61x** |
| Stage 5 | Đọc `Exchange (7)` + `HashAggregate (8)` (AQE) | 5 | `182.5 MB` / 0 | 17.69s | 18.12s | **1.02x** |

Chi phí lớn nhất thực tế nằm ở **Stage 0** (`299.6s` tổng executor time, `max/P50 = 4.16x`, chủ yếu do khởi động nguội vì phép đo này không có warm-up: ở scale-out cùng 2 worker, tỷ lệ này là 4.26x ở lượt warm-up nhưng chỉ 1.44-1.81x ở 4 lượt sau) và lượng dữ liệu shuffle `529.2 MB` qua `Exchange (4)`, trong khi `Stage 5` (`Exchange (7)`) phân bổ tải gần như đều (`44.7–45.6 MB/task`, `max/P50 = 1.02x`).
