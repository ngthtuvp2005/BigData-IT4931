# Event Schema (GH Archive)

Khảo sát từ file mẫu `2025-01-01-12.json.gz` (223,540 bản ghi, 0 dòng lỗi).

## 1. Các trường chung

Mỗi dòng là một JSON object có 7 trường xuất hiện ở mọi bản ghi và 1 trường tùy chọn (`org`, xuất hiện ở 15.73% bản ghi khi repo thuộc tổ chức):

| Trường JSON | Kiểu | Tỷ lệ có dữ liệu | Mô tả |
|---|---|---:|---|
| `id` | `STRING` | 100.0% | Mã sự kiện |
| `type` | `STRING` | 100.0% | Loại sự kiện |
| `created_at` | `STRING` (ISO-8601 UTC) | 100.0% | Thời điểm phát sinh |
| `public` | `BOOLEAN` | 100.0% | Sự kiện công khai hay không |
| `actor.id` / `actor.login` | `BIGINT` / `STRING` | 100.0% | Tài khoản thực hiện |
| `repo.id` / `repo.name` | `BIGINT` / `STRING` | 100.0% | Repository (`owner/repo`) |
| `org.id` / `org.login` | `BIGINT` / `STRING` | 15.73% | Tổ chức sở hữu repo (`NULL` với repo cá nhân) |
| `payload` | `OBJECT` | 100.0% | Dữ liệu chi tiết, cấu trúc thay đổi theo `type` |

## 2. Phân bố loại sự kiện và các khóa trong `payload`

| Loại sự kiện (`type`) | Số bản ghi (mẫu 1h) | Tỷ lệ | Các trường chính trong `payload` |
|---|---:|---:|---|
| `PushEvent` | 168,413 | 75.34% | `push_id`, `size`, `distinct_size`, `ref`, `head`, `before`, `commits[]` |
| `CreateEvent` | 19,203 | 8.59% | `ref`, `ref_type`, `master_branch`, `description`, `pusher_type` |
| `PullRequestEvent` | 10,465 | 4.68% | `action`, `number`, `pull_request` (`merged`, `additions`, `deletions`, `changed_files`, ...) |
| `WatchEvent` | 8,628 | 3.86% | `action` |
| `IssueCommentEvent` | 4,989 | 2.23% | `action`, `issue`, `comment` |
| `DeleteEvent` | 4,056 | 1.81% | `ref`, `ref_type`, `pusher_type` |
| `IssuesEvent` | 1,850 | 0.83% | `action`, `issue` (`number`, `state`, `comments`, ...) |
| `ForkEvent` | 1,712 | 0.77% | `forkee` |
| `PullRequestReviewEvent` | 1,678 | 0.75% | `action`, `pull_request`, `review` |
| `ReleaseEvent` | 838 | 0.37% | `action`, `release` |
| `PullRequestReviewCommentEvent` | 764 | 0.34% | `action`, `pull_request`, `comment` |
| `PublicEvent` | 421 | 0.19% | rỗng |
| `MemberEvent` | 269 | 0.12% | `action`, `member` |
| `GollumEvent` | 145 | 0.06% | `pages[]` |
| `CommitCommentEvent` | 109 | 0.05% | `comment` |

## 3. Nhận xét từ mẫu dữ liệu
- Cấu trúc `payload` khác nhau hoàn toàn giữa các loại event. Nếu gộp tất cả thành một bảng rộng thì phần lớn các cột sẽ bị `NULL`.
- Các trường như `PushEvent.payload.commits[]` hay nội dung comment chứa nhiều text dài, làm dung lượng file JSON lớn gấp nhiều lần phần dữ liệu thực sự dùng để phân tích.
- Tần suất giữa các loại sự kiện chênh lệch rất lớn (`PushEvent` chiếm 75.34% trên mẫu 1 giờ và 67.2% trên toàn bộ 15 ngày, trong khi các loại cuối dưới 0.2%).
