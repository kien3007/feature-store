# Hướng dẫn đọc code `fsmon`

Tài liệu này đi theo **một snapshot** từ lúc chạy lệnh tới lúc dữ liệu vào online store, và chỉ ra file và hàm nào làm việc gì. Đọc theo thứ tự dưới đây là hiểu toàn bộ dự án.

## 1. Bức tranh chung

```text
dataset/*.csv ──ingest──▶ data/raw/*.parquet
                               │
                          transform           (tính 4 feature view bằng SQL)
                               ▼
                 data/staging/snapshot_ts=T/   (chờ kiểm tra)
                               │
                            audit              (14 check → pass / warn / fail)
                 ┌─────────────┴─────────────┐
            pass / warn                     fail
                 ▼                           ▼
        data/published/  ──materialize──▶  online store (SQLite)
                 │                    data/quarantine/snapshot_ts=T/
              verify  (online có trả đúng dữ liệu không)
                 ▼
              report  (thời gian chạy, báo cáo Evidently, cảnh báo)
```

- **Feast** chỉ đọc `data/published/`, nên snapshot chưa qua kiểm tra không bao giờ tới được mô hình.
- **`fsmon`** (viết tắt của *feature store monitor*) là phần tự viết: tính feature, kiểm tra, rồi mới đưa vào Feast.

## 2. Cấu hình: `config.py`

Mọi hàm đều nhận tham số `settings` đầu tiên. `settings` được tạo bởi `load_settings()`, hàm này đọc 2 file:

| File | Chứa gì | Ví dụ thuộc tính trong `settings` |
| --- | --- | --- |
| `config/pipeline.yaml` | thư mục dữ liệu, chu kỳ chạy, DuckDB, PostgreSQL | `settings.raw_dir`, `settings.published_dir`, `settings.dsn`, `settings.active_window_days` |
| `config/checks.yaml` | feature của từng view, ngưỡng của từng check | `settings.views`, `settings.check_cfg("psi")`, `settings.baseline_window` |

Muốn đổi ngưỡng hay thư mục thì sửa file YAML, không cần sửa code.

## 3. Đi theo một snapshot

Lệnh `fsmon run --snapshot-ts 2019-10-01` (trong `cli.py`) gọi `run_snapshot()` trong **`runner.py`**. Hàm này gọi lần lượt các bước dưới đây. Mỗi bước cũng là một task trong DAG Airflow (`dags/snapshot_pipeline.py`).

Airflow gọi các bước thế nào: mỗi task là một `ExternalPythonOperator`. Airflow chạy hàm của task bằng Python của môi trường pipeline (`/opt/fsmon-venv`, có Feast, DuckDB, Evidently), và hàm đó gọi một hàm trong **`tasks.py`** (`tasks.transform`, `tasks.audit`, …). Các lệnh CLI từng bước (`fsmon transform`, `fsmon audit`, …) gọi đúng các hàm đó, nên chạy tay và chạy trong Airflow giống hệt nhau.

### Bước 1 · Transform: `runner.step_transform()` → `transform.transform()`

1. Tạo một dòng mới trong bảng `snapshot_runs` với trạng thái `running` (`store.create_run`).
2. Với mỗi view, lấy câu SQL tương ứng trong `transform.py` (`sql_customer_profile`, `sql_customer_activity_7d`, …), chạy bằng DuckDB và ghi kết quả ra `staging/snapshot_ts=T/<view>.parquet`.
3. Ghi `manifest.json`: run_id, thời điểm giao dịch mới nhất (để đo độ tươi), số dòng.

Mọi câu SQL đều lọc `event_ts < T`, tức là **không dùng dữ liệu tương lai**.

### Bước 2 · Audit: `runner.step_audit()`

1. Lấy baseline: tối đa 7 snapshot đã publish trước T (`store.published_runs`).
2. Với mỗi view, tạo một `CheckContext` rồi gọi `check_one_view()`, hàm này chạy các check trong thư mục `checks/`:

   | File | Check |
   | --- | --- |
   | `checks/schema.py` | `schema_match` (đúng cột, đúng kiểu), `key_duplicate_rate` (trùng khóa) |
   | `checks/volume.py` | `row_count`, `row_count_change`, `entity_coverage`, `freshness_lag` |
   | `checks/values.py` | `null_rate`, `inf_nan_count`, `out_of_range_rate`, `distinct_count` |
   | `checks/drift.py` | `psi`, `mean_shift_z`, `mean` |

   Mỗi check trả về một danh sách `Metric` (định nghĩa trong `store.py`). Hàm `grade()` trong `checks/__init__.py` so giá trị với ngưỡng để ra `pass` / `warn` / `fail`.
3. `decide()` gộp lại thành quyết định của cổng:
   - có check **blocker** bị fail → `fail`
   - không có blocker fail nhưng có warn → `warn`
   - còn lại → `pass`
4. Ghi metric vào bảng `snapshot_metrics`, ghi quyết định vào `manifest.json`.

### Bước 3a · Quarantine (khi `fail`): `runner.step_quarantine()`

Chuyển thư mục snapshot từ `staging/` sang `quarantine/`, ghi cảnh báo vào `data/alerts.log` (`alert.py`). Online store **không đổi**.

### Bước 3b · Publish và verify (khi `pass` hoặc `warn`)

- `runner.step_publish()` → `publish.publish()`:
  1. `merge_into_published()`: bỏ dòng cũ cùng mốc T rồi nối dữ liệu mới vào `published/<view>.parquet`. Ghi qua file tạm, nên chạy lại không sinh dòng trùng.
  2. `ensure_applied()`: chỉ chạy `feast apply` khi định nghĩa trong `feature_repo/` thay đổi.
  3. `materialize()`: đẩy snapshot vào online store, trừ khi snapshot cũ hơn snapshot đang phục vụ.
- `runner.step_verify()` → `verify_online.verify()`: lấy 300 khách, so giá trị online với `published/`. Khớp dưới 99% thì gọi `handle_failed_after_gate()`: gỡ snapshot ra, chuyển sang quarantine và dựng lại online store từ snapshot tốt gần nhất (`publish.restore_online()`).

### Bước 4 · Report: `runner.step_report()`

1. Tính `run_duration_s` (`make_duration_metric()`), chỉ so với các lần chạy cùng môi trường.
2. Chốt trạng thái cuối của lần chạy.
3. Nếu snapshot warn hoặc fail: sinh báo cáo Evidently (`report.py`).
4. Nếu publish kèm warn: ghi cảnh báo.

## 4. Các file còn lại

| File | Việc |
| --- | --- |
| `ingest.py` | Chạy một lần: CSV → Parquet, bỏ số thẻ và CVV |
| `db.py` | Mở kết nối DuckDB (giới hạn RAM, múi giờ UTC) |
| `store.py` | Đọc và ghi 2 bảng `snapshot_runs`, `snapshot_metrics` trong PostgreSQL |
| `faults.py` | Tiêm lỗi cho demo (`null_spike`, `schema_drop`, …) |
| `tasks.py` | Điểm vào của từng bước, dùng chung cho Airflow (ExternalPythonOperator) và CLI |
| `cli.py` | Lệnh `fsmon` để chạy tay hoặc từ Makefile |
| `runner.approve()` | Duyệt tay: publish một snapshot đang bị quarantine |
| `feature_repo/` | Định nghĩa Feast: entity, 4 feature view, 2 feature service |

## 5. Gợi ý trình bày

1. Bắt đầu từ bức tranh ở mục 1, nhấn mạnh **một cổng duy nhất** trước `published/`.
2. Mở `transform.py`, đọc một câu SQL (ví dụ `sql_customer_activity_7d`) để thấy feature được tính thế nào và điều kiện `event_ts < T`.
3. Mở `runner.decide()` để thấy luật của cổng chỉ có vài dòng.
4. Chạy `make demo` để cho thấy cổng chặn lỗi thật.

## 6. Từ khóa

| Từ | Nghĩa |
| --- | --- |
| snapshot | Toàn bộ giá trị feature tại một mốc thời gian T |
| baseline | Tối đa 7 snapshot đã publish gần nhất, dùng để so sánh |
| blocker / advisory | Check chặn snapshot / check chỉ cảnh báo |
| materialize | Đẩy dữ liệu từ offline store vào online store |
| idempotent | Chạy lại nhiều lần vẫn cho cùng kết quả, không sinh dòng trùng |
| PSI | Chỉ số đo phân phối thay đổi bao nhiêu (trên 0,25 là lệch mạnh) |
