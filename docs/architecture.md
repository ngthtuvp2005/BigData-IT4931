# Kiến trúc hệ thống

## 1. Luồng dữ liệu

```mermaid
flowchart LR
    SRC["GH Archive (.json.gz)"] --> ING["Ingestion (download_gharchive.py)"]
    ING --> RAW["MinIO - gharchive-raw"]
    RAW --> SPK["Spark 3.5.4 trên Kubernetes"]
    SPK --> ICE["Iceberg / Parquet - gharchive-warehouse"]
    CAT["Iceberg REST Catalog"] <--> SPK
    CAT <--> TRI["Trino 464"]
    ICE <--> TRI
    TRI --> SUP["Apache Superset 4.0.2"]
```

Toàn bộ các thành phần (MinIO, Iceberg REST Catalog, Spark, Trino, Superset) chạy trong namespace `bigdata` trên cụm Kubernetes `kind` gồm 2 node (1 control-plane và 1 worker). Dữ liệu của MinIO và file SQLite của Iceberg Catalog được mount ra ổ đĩa host để không bị mất khi tạo lại cụm.

## 2. Tổ chức lưu trữ
- **Raw (`gharchive-raw`):** Giữ nguyên các file `.json.gz` tải theo giờ từ GH Archive theo thư mục `raw/year=YYYY/month=MM/day=DD/`. Không chỉnh sửa file gốc để có thể chạy lại ETL khi cần.
- **Curated (`gharchive-warehouse`):** Dữ liệu đã parse và lọc lỗi từ Spark, lưu ở định dạng Parquet (nén Snappy) và quản lý bảng bằng Apache Iceberg.
- **Serving (Trino + Superset):** Trino đọc trực tiếp các bảng Iceberg trên MinIO qua REST Catalog để phục vụ truy vấn phân tích và cấp dữ liệu cho dashboard Superset.

## 3. Lựa chọn công nghệ

| Thành phần | Công nghệ chọn | Lý do |
|---|---|---|
| Hạ tầng cụm | Kubernetes (`kind` 2 node) | Dễ mở rộng số worker Spark bằng `kubectl scale`, thử nghiệm tắt pod trực tiếp bằng `kubectl delete pod`, và tắt bớt Trino/Superset khi chạy benchmark Spark để tránh thiếu RAM. |
| Lưu trữ đối tượng | MinIO | Nhẹ hơn HDFS khi chạy trên Kubernetes, hỗ trợ chuẩn S3 nên cả Spark (S3A) và Trino (Native S3) đều kết nối trực tiếp được. |
| Định dạng bảng | Parquet + Apache Iceberg | Parquet lưu theo cột giúp đọc nhanh và nén tốt; Iceberg quản lý metadata, hỗ trợ ghi đè nguyên tử theo partition và mở rộng schema sau này. |
| Catalog | Iceberg REST Catalog (SQLite) | Nhẹ hơn Hive Metastore (giới hạn 512 MiB RAM trong `infra/02-iceberg-rest.yaml`), cấu hình gọn, dùng chung được giữa Spark 3.5.4 và Trino 464. |
| Mô hình dữ liệu | Bảng chung `events_core` + bảng riêng cho Push/PR/Issue | Tránh gom hết trường của 15 loại event vào 1 bảng gây nhiều cột NULL, đồng thời vẫn tổng hợp nhanh trên toàn bộ sự kiện. |
| Partition | Chính: `event_date`; đối chiếu: `(event_date, event_type)` | `PushEvent` chiếm 67.2% toàn bộ dữ liệu trong khi nhiều loại sự kiện khác dưới 1%, nên chỉ chia theo `event_date`; Iceberg tự gom dữ liệu cùng ngày khi ghi nên không sinh nhiều file nhỏ. |

## 4. Hạn chế của môi trường triển khai
- Cụm chỉ có 1 control-plane và 1 worker do chạy trên laptop 16 GB RAM, nên chưa có HA ở mức node; các thí nghiệm chịu lỗi tập trung ở mức pod/executor của Spark và Kubernetes.
- Vì tất cả container chạy chung trên 1 máy vật lý (chung CPU, RAM, ổ đĩa), khi tăng từ 2 lên 4 Spark worker sẽ có tranh chấp tài nguyên làm tốc độ tăng không đạt mức tuyến tính.
- MinIO chạy 1 node nên chưa bật Erasure Coding phân tán nhiều ổ đĩa.
