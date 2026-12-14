# Hướng dẫn cài đặt và chạy lại

Tài liệu này mô tả thứ tự triển khai và chạy lại toàn bộ hệ thống từ đầu (Kubernetes, MinIO, Iceberg REST, Spark ETL, Trino, Superset và 6 thí nghiệm Spark). Các lệnh bên dưới viết theo PowerShell trên Windows; nếu dùng Linux/macOS, chỉ cần thay đường dẫn thư mục host và cú pháp biến shell (`pod=$(kubectl ...)`).

## 1. Yêu cầu môi trường và chọn cấu hình theo RAM

- Docker Desktop (WSL 2 trên Windows)
- `kind` >= 0.24, `kubectl` >= 1.30, Python >= 3.10
- Ổ đĩa trống tối thiểu 45-50 GB (khoảng 31 GB cho dữ liệu raw, 4-5 GB cho bảng Iceberg và ảnh Docker)

Tùy dung lượng RAM máy host, chọn một trong hai cấu hình sau trong suốt quá trình chạy:

| Hạng mục | Option A: Máy 16 GB RAM (mặc định của repo) | Option B: Máy 32 GB+ RAM |
|---|---|---|
| `.wslconfig` (Windows) | `memory=11GB`, `processors=12`, `swap=4GB` | `memory=24GB`, `processors=16`, `swap=4GB` |
| Chế độ chạy dịch vụ | Chạy luân phiên: tắt `spark-worker` khi dùng Trino/Superset và ngược lại | Có thể bật song song cả Spark, Trino và Superset |
| Cấu hình `infra/03-spark.yaml` | Giữ nguyên mặc định (`--cores 2 --memory 1200m`, limit `1900Mi`) | Có thể tăng mỗi worker lên `--cores 4 --memory 2g`, limit `2560Mi` |
| Cấu hình `infra/04-trino.yaml` | Giữ nguyên mặc định (`-Xmx2400M`, `query.max-memory-per-node=1600MB`, limit `3400Mi`) | Có thể tăng lên `-Xmx4G`, `query.max-memory-per-node=3GB`, limit `5Gi` |
| Spark ETL 15 ngày | Chia làm 2 lượt (6 ngày đầu kèm `--also-write-by-type`, 9 ngày sau bỏ cờ này) | Có thể chạy gộp hoặc tách 2 lượt giống Option A để giữ đúng 6 ngày đối chiếu |

## 2. Dựng cụm Kubernetes và các dịch vụ nền

1. Tạo thư mục lưu trữ bền vững trên máy host và sửa trường `hostPath` trong `infra/kind-config.yaml` cho khớp (lưu ý dùng dấu `/` kể cả trên Windows, ví dụ `D:/BigData-IT4931-Data/minio`):
   ```powershell
   mkdir D:\BigData-IT4931-Data\minio
   ```
2. Tạo cụm `kind` 2 node (`bigdata-control-plane` và `bigdata-worker`):
   ```powershell
   kind create cluster --name bigdata --config infra/kind-config.yaml
   kubectl get nodes
   ```
3. Build image Spark 3.5.4 có sẵn JAR Iceberg và Hadoop-AWS rồi nạp vào cụm:
   ```powershell
   docker build -t bigdata-spark:3.5.4 spark/
   kind load docker-image bigdata-spark:3.5.4 --name bigdata
   ```
4. Triển khai namespace, MinIO, Iceberg REST Catalog và Spark:
   ```powershell
   kubectl apply -f infra/00-namespace.yaml -f infra/01-minio.yaml -f infra/02-iceberg-rest.yaml -f infra/03-spark.yaml
   ```
5. Chờ các dịch vụ sẵn sàng và job khởi tạo bucket hoàn tất trước khi sang bước 3:
   ```powershell
   kubectl -n bigdata rollout status deployment/minio deployment/iceberg-rest deployment/spark-master
   kubectl -n bigdata wait --for=condition=complete job/minio-init-buckets --timeout=120s
   Invoke-RestMethod http://localhost:8181/v1/config
   ```
   Các cổng mở sẵn trên máy host:
   - MinIO API / Console: `http://localhost:9000` / `http://localhost:9001` (`minioadmin` / `minioadmin123`)
   - Spark Master UI: `http://localhost:8080`
   - Iceberg REST API: `http://localhost:8181`

## 3. Tải dữ liệu GH Archive

Tải đủ 15 ngày (`2025-01-01` đến `2025-01-15`, 360 file `.json.gz`, dung lượng **30.56 GiB**):

```powershell
pip install -r ingestion/requirements.txt
python ingestion/download_gharchive.py --start-date 2025-01-01 --end-date 2025-01-15 --workers 6
```

Nếu chỉ muốn kiểm thử nhanh pipeline với ít dữ liệu hơn, truyền khoảng nhỏ trước (ví dụ 3 giờ đầu):

```powershell
python ingestion/download_gharchive.py --start-date 2025-01-01 --end-date 2025-01-01 --hours 0-2 --workers 4
```

Kiểm tra: mở MinIO Console (`http://localhost:9001`) xem bucket `gharchive-raw` đã đủ 360 file (script chạy idempotent, nếu mất mạng chỉ cần chạy lại cùng lệnh để tải nốt các file còn thiếu).

## 4. Chạy Spark ETL (Raw JSON sang Iceberg)

Copy script ETL vào pod `spark-master` và bật 4 worker:

```powershell
kubectl -n bigdata scale deployment/spark-worker --replicas=4
kubectl -n bigdata rollout status deployment/spark-worker
$pod = (kubectl -n bigdata get pod -l app=spark-master -o jsonpath='{.items[0].metadata.name}')
kubectl -n bigdata cp spark/etl_gharchive.py "${pod}:/tmp/etl_gharchive.py"
```

### Option A (16 GB RAM): chạy tách 2 lượt để tránh OOM khi ghi bảng đối chiếu
Lượt 1 (6 ngày đầu, ghi 4 bảng Silver và bảng đối chiếu `events_core_by_type` cho thí nghiệm partitioning):
```powershell
kubectl -n bigdata exec $pod -- sh -c '/opt/spark/bin/spark-submit \
  --master spark://spark-master.bigdata.svc.cluster.local:7077 \
  --conf spark.driver.host=$(hostname -i) \
  --driver-memory 700m --executor-memory 800m --executor-cores 2 \
  /tmp/etl_gharchive.py --start-date 2025-01-01 --end-date 2025-01-06 --also-write-by-type'
```

Lượt 2 (9 ngày còn lại, chỉ ghi 4 bảng Silver chính):
```powershell
kubectl -n bigdata exec $pod -- sh -c '/opt/spark/bin/spark-submit \
  --master spark://spark-master.bigdata.svc.cluster.local:7077 \
  --conf spark.driver.host=$(hostname -i) \
  --driver-memory 700m --executor-memory 800m --executor-cores 2 \
  /tmp/etl_gharchive.py --start-date 2025-01-07 --end-date 2025-01-15'
```

### Option B (32 GB+ RAM)
Nếu đã tăng `spark-worker` trong `infra/03-spark.yaml` lên `--cores 4 --memory 2g`, có thể tăng `--executor-memory 1500m --executor-cores 4` ở các lệnh trên để rút ngắn thời gian ETL. Vẫn nên tách 6 ngày đầu với `--also-write-by-type` nếu muốn tái lập đúng số liệu đối chiếu 6 ngày trong thí nghiệm partitioning.

Kiểm tra sau ETL (phải thấy đủ 5 bảng `events_core`, `events_core_by_type`, `push_events`, `pr_events`, `issue_events`):
```powershell
Invoke-RestMethod http://localhost:8181/v1/namespaces/gharchive/tables
```

## 5. Triển khai Trino và chạy 5 truy vấn phân tích

- **Option A (16 GB RAM):** scale `spark-worker` về `0` trước khi bật Trino để tránh thiếu RAM:
  ```powershell
  kubectl -n bigdata scale deployment/spark-worker --replicas=0
  ```
- **Option B (32 GB+ RAM):** có thể bỏ qua bước scale `spark-worker` về `0`.

Triển khai Trino và chờ trạng thái `starting` chuyển thành `False`:
```powershell
kubectl apply -f infra/04-trino.yaml
kubectl -n bigdata rollout status deployment/trino
Invoke-RestMethod http://localhost:8082/v1/info
```

Khi `starting` là `False`, chạy toàn bộ 5 file SQL phân tích (thêm `--force` để chạy lại đè các file CSV sẵn có trong repo) rồi khởi tạo 7 bảng tổng hợp tầng Gold phục vụ Dashboard Superset:
```powershell
python sql/run_analytics.py --trino-url http://localhost:8082 --force
python sql/create_gold_tables.py --trino-url http://localhost:8082
```

Trino Web UI: `http://localhost:8082`. Kết quả CSV lưu tại `sql/results/` và 7 bảng `iceberg.gharchive.gold_*` sẵn sàng cho bước import Dashboard ở mục 6.

## 6. Triển khai Apache Superset

```powershell
docker build -t bigdata-superset:4.0.2 dashboard/
kind load docker-image bigdata-superset:4.0.2 --name bigdata
kubectl apply -f infra/05-superset.yaml
kubectl -n bigdata rollout status deployment/superset
```

Lần khởi chạy đầu tiên Superset mất khoảng 1-2 phút để khởi tạo metadata và tạo tài khoản `admin`. Kiểm tra đến khi trả về `OK`:
```powershell
Invoke-RestMethod http://localhost:8088/health
```

Mở `http://localhost:8088` (`admin` / `admin123`), kết nối tới Trino bằng URI:
`trino://bigdata@trino.bigdata.svc.cluster.local:8080/iceberg/gharchive`

Chi tiết 7 biểu đồ cần tạo xem tại [dashboard/README.md](../dashboard/README.md).

## 7. Chạy 6 thí nghiệm hệ thống trên Spark

- **Option A (16 GB RAM):** tạm scale `trino` và `superset` về `0` trước khi chạy thí nghiệm Spark:
  ```powershell
  kubectl -n bigdata scale deployment/trino deployment/superset --replicas=0
  ```
- **Option B (32 GB+ RAM):** giữ nguyên `trino` và `superset` nếu không thiếu RAM.

Copy bộ script thí nghiệm vào pod `spark-master`:
```powershell
$pod = (kubectl -n bigdata get pod -l app=spark-master -o jsonpath='{.items[0].metadata.name}')
kubectl -n bigdata cp experiments/run_spark_experiments.py "${pod}:/tmp/run_spark_experiments.py"
kubectl -n bigdata cp experiments/run_one_exp.sh "${pod}:/tmp/run_one_exp.sh"
kubectl -n bigdata cp experiments/run_batch1.sh "${pod}:/tmp/run_batch1.sh"
```

### 7.1. Bốn thí nghiệm đầu (`json-vs-parquet`, `partitioning`, `data-scale`, `execution-plan`)

- **Option A (16 GB RAM, khớp mặc định worker `1200m / 2 cores`):** chạy từng thí nghiệm với `2` workers:
  ```powershell
  kubectl -n bigdata scale deployment/spark-worker --replicas=2
  kubectl -n bigdata rollout status deployment/spark-worker

  # 1) Raw JSON vs Iceberg/Parquet (lat cat 2 ngay 2025-01-01..2025-01-02)
  kubectl -n bigdata exec $pod -- sh -c '/opt/spark/bin/spark-submit --master spark://spark-master.bigdata.svc.cluster.local:7077 --conf spark.driver.host=$(hostname -i) --driver-memory 700m --executor-memory 850m --executor-cores 2 /tmp/run_spark_experiments.py --experiment json-vs-parquet --start-date 2025-01-01 --end-date 2025-01-02 --workers-label 2 --runs 3 --out-dir /tmp/exp_out'

  # 2) Partitioning (Layout A vs Layout B tren cung 6 ngay trung khop)
  kubectl -n bigdata exec $pod -- sh /tmp/run_one_exp.sh partitioning 2 3

  # 3) Data scale (3 -> 9 -> 15 ngay)
  kubectl -n bigdata exec $pod -- sh /tmp/run_one_exp.sh data-scale 2 3

  # 4) Execution plan va bang chung key skew
  kubectl -n bigdata exec $pod -- sh /tmp/run_one_exp.sh execution-plan 2 1
  ```

- **Option B (32 GB+ RAM, chỉ dùng khi đã tăng `spark-worker` lên `--cores 4 --memory 2g`):** có thể chạy gộp 4 thí nghiệm trên bằng 1 lệnh:
  ```powershell
  kubectl -n bigdata scale deployment/spark-worker --replicas=2
  kubectl -n bigdata rollout status deployment/spark-worker
  kubectl -n bigdata exec $pod -- sh /tmp/run_batch1.sh
  ```

### 7.2. Thí nghiệm Scale-out (1 -> 2 -> 4 workers)

```powershell
foreach ($w in 1, 2, 4) {
  kubectl -n bigdata scale deployment/spark-worker --replicas=$w
  kubectl -n bigdata rollout status deployment/spark-worker
  kubectl -n bigdata exec $pod -- sh /tmp/run_one_exp.sh scale-out $w 4 1
}
```

### 7.3. Thí nghiệm Fault Tolerance (xóa nóng 1 worker giữa lúc shuffle)

Chạy script tự động từ thư mục gốc của repo (cần `kubectl` đã trỏ đúng cụm `kind-bigdata`; trên máy 16 GB hãy scale `trino`/`superset` về `0` trước như ở đầu mục 7):

```powershell
python experiments/run_fault_tolerance.py --runs 3 --min-stage-id 12
```

Mỗi lượt, script bật 4 worker, chạy 1 lượt warm-up, chờ dòng `[warmup 1/1]` rồi theo dõi Spark UI REST API (cổng 4040). Chỉ khi `stageId >= 12`, `shuffleReadBytes > 0` và `numActiveTasks > 0`, script mới xóa nóng 1 pod `spark-worker` (`kubectl delete pod --grace-period=0 --force`) và đo thời gian pod thay thế Ready. Log và kết quả được ghi vào `experiments/fault-tolerance/fault_recovery.log` và `results.json`.

Log đúng sẽ có `Lost executor` nằm sau dòng warm-up, kèm `FetchFailedException` hoặc `Lost task ... in stage 12.0`, và checksum khớp với thí nghiệm scale-out. Mỗi lượt mất khoảng 6-7 phút vì Spark phải chờ hết timeout fetch shuffle từ executor đã mất.

### 7.4. Copy kết quả thí nghiệm ra máy host

```powershell
kubectl -n bigdata cp "${pod}:/tmp/exp_out" ./exp_out
```

## 8. Tắt và bật lại hệ thống mà không mất dữ liệu

- Toàn bộ file raw (`gharchive-raw/`), bảng Parquet (`gharchive-warehouse/`) và metadata catalog (`.iceberg-catalog/iceberg.db`) nằm trên thư mục host mount vào node `kind`.
- Khi không cần sử dụng, có thể thoát hoàn toàn Docker Desktop để giải phóng RAM; khi mở lại Docker Desktop, các pod tự khởi động lại và giữ nguyên 5 bảng Iceberg.
- Nếu vừa chạy xong thí nghiệm Spark (Option A) và muốn mở lại Trino/Superset để demo dashboard:
  ```powershell
  kubectl -n bigdata scale deployment/spark-worker --replicas=0
  kubectl -n bigdata scale deployment/trino deployment/superset --replicas=1
  kubectl -n bigdata rollout status deployment/trino deployment/superset
  ```
