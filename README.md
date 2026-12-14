# BigData-IT4931

Bài tập lớn môn Lưu trữ và xử lý dữ liệu lớn (IT4931) - Nhóm 7.

**Đề tài 3:** Mining the Global Open-Source Software Ecosystem

## Thành viên
| Họ tên | MSSV |
|---|---|
| Hoàng Minh Khôi | 20230042 |
| Nguyễn Thanh Tú | 20230075 |
| Đinh Việt Hùng | 20230033 |

## Kiến trúc
`GH Archive -> Ingestion (Python) -> MinIO -> Spark 3.5.4 -> Iceberg/Parquet -> Trino 464 -> Superset 4.0.2`, toàn bộ dịch vụ chạy trên Kubernetes (`kind` 2 node). Dữ liệu: 15 ngày (`2025-01-01` đến `2025-01-15`), 360 file, 30.56 GiB nén, 75,367,614 sự kiện.

## Dựng lại hệ thống
Cần Docker Desktop (WSL 2), `kind`, `kubectl`, Python >= 3.10, 16 GB RAM và khoảng 50 GB ổ đĩa trống. Các lệnh dưới viết cho PowerShell, chạy từ thư mục gốc của repo. Hướng dẫn đầy đủ, gồm cấu hình RAM và cách chạy lại thí nghiệm: [docs/setup.md](docs/setup.md).

**1. Tạo cụm và dịch vụ nền.** Trước tiên sửa `hostPath` trong `infra/kind-config.yaml` thành thư mục dữ liệu trên máy bạn.
```powershell
kind create cluster --name bigdata --config infra/kind-config.yaml
docker build -t bigdata-spark:3.5.4 spark/
kind load docker-image bigdata-spark:3.5.4 --name bigdata
kubectl apply -f infra/00-namespace.yaml -f infra/01-minio.yaml -f infra/02-iceberg-rest.yaml -f infra/03-spark.yaml
kubectl -n bigdata get pods
```

**2. Tải dữ liệu vào MinIO.** Để thử nhanh, đổi `--end-date` thành `2025-01-01`.
```powershell
pip install -r ingestion/requirements.txt
python ingestion/download_gharchive.py --start-date 2025-01-01 --end-date 2025-01-15 --workers 6
```

**3. Chạy Spark ETL** theo [mục 4 của docs/setup.md](docs/setup.md) (chia 2 lượt trên máy 16 GB RAM).

**4. Chạy Trino, 5 nhóm truy vấn và tạo bảng Gold.**
```powershell
kubectl -n bigdata scale deployment/spark-worker --replicas=0
kubectl apply -f infra/04-trino.yaml
kubectl -n bigdata rollout status deployment/trino
python sql/run_analytics.py --trino-url http://localhost:8082 --force
python sql/create_gold_tables.py --trino-url http://localhost:8082
```

**5. Mở dashboard.**
```powershell
docker build -t bigdata-superset:4.0.2 dashboard/
kind load docker-image bigdata-superset:4.0.2 --name bigdata
kubectl apply -f infra/05-superset.yaml
```
Vào `http://localhost:8088` rồi import `dashboard/gharchive_superset_dashboard.zip` theo [dashboard/README.md](dashboard/README.md).

| Dịch vụ | Địa chỉ |
|---|---|
| MinIO Console | `http://localhost:9001` |
| Spark Master UI | `http://localhost:8080` |
| Trino | `http://localhost:8082` |
| Superset | `http://localhost:8088` |

## Cấu trúc thư mục
- `docs/` - tài liệu: [đề bài](docs/project-brief.md), [kiến trúc](docs/architecture.md), [event schema](docs/event-schema.md), [đặc tả biến đổi](docs/transformation-spec.md), [chất lượng dữ liệu](docs/data-quality.md), [hướng dẫn cài đặt](docs/setup.md)
- `infra/` - cấu hình triển khai Kubernetes
- `ingestion/` - tải dữ liệu GH Archive
- `spark/` - job Spark xử lý dữ liệu
- `sql/` - định nghĩa bảng và truy vấn phân tích (Trino)
- `dashboard/` - dashboard
- `experiments/` - script, log và kết quả thí nghiệm
- `reports/` - báo cáo cuối kỳ ([Nhóm_07.pdf](reports/Nhóm_07.pdf)), slide ([slides.pptx](reports/slides.pptx))
