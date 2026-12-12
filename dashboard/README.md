# Dashboard Superset

## 1. Đăng nhập
- Địa chỉ: `http://localhost:8088`
- Tài khoản: `admin` / `admin123`

## 2. Kết nối Trino
1. Vào **Settings -> Database Connections -> + Database**.
2. Chọn **Trino** (hoặc **Other**) và nhập SQLAlchemy URI:
   ```text
   trino://bigdata@trino.bigdata.svc.cluster.local:8080/iceberg/gharchive
   ```
3. Bấm **Test Connection** rồi bấm **Connect**.

## 3. Khôi phục nhanh từ bản export
Nhóm đã xuất sẵn toàn bộ cấu hình kết nối Trino, 7 dataset và 7 biểu đồ trong tệp `dashboard/gharchive_superset_dashboard.zip`:
1. Chạy `python sql/create_gold_tables.py --trino-url http://localhost:8082` để khởi tạo 7 bảng `iceberg.gharchive.gold_*` trên Trino.
2. Trong Superset, vào **Dashboards -> biểu tượng Import (mũi tên lên)** ở góc phải trên.
3. Chọn tệp `dashboard/gharchive_superset_dashboard.zip` rồi bấm **Import**.
4. Mở dashboard **GH Archive Open-Source Ecosystem** (`/superset/dashboard/gharchive-oss-ecosystem/`).

## 4. Các biểu đồ chính
Nếu muốn dựng thủ công trong **SQL -> SQL Lab**, chạy các file trong thư mục `sql/` rồi tạo biểu đồ và gom vào dashboard `GH Archive Open-Source Ecosystem`:

1. `sql/01_event_volume_and_active_repos.sql`: biểu đồ cột số sự kiện theo `event_type` và biểu đồ đường số sự kiện, số repo hoạt động theo `event_date`.
2. `sql/02_contributors_and_activity_patterns.sql`: biểu đồ cột xếp chồng Top 20 repo theo `unique_contributors` tách theo `Push / PR / Issue / Fork / Watch`, kèm biểu đồ đường quỹ đạo tăng trưởng (`cumulative_events`) theo `event_date`.
3. `sql/03_contributor_concentration_and_issue_pr.sql`: bảng/biểu đồ phân tán `top1_share_pct` vs `top10pct_share_pct` và tỷ lệ `pr_to_issue_ratio`, `pr_merge_rate_pct`.
4. `sql/04_temporal_and_fast_growing_repos.sql`: heatmap hoạt động theo `dow_iso` x `event_hour` (UTC) và bảng Top 25 repo tăng trưởng nhanh nhất.
5. `sql/05_community_health_index.sql`: biểu đồ cột ngang Top 20 repo theo chỉ số CHI (đã loại `WatchEvent` và `ForkEvent`) cùng `decentralization_score` và `collab_ratio`.
