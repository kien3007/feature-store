# Môi trường Airflow

Airflow 3.3.2 chạy trong Docker (LocalExecutor, metadata DB `airflow` trong PostgreSQL của Compose).
Máy phát triển là Windows chưa có distro Ubuntu trong WSL2, mà Airflow không chạy native trên Windows,
nên image `fsmon-airflow` tách hai môi trường:

| Môi trường | Ở đâu | Gồm |
| --- | --- | --- |
| Airflow | Python hệ thống của image `apache/airflow:3.3.2-python3.11` | Airflow + provider chuẩn, theo constraints chính thức |
| Pipeline | `/opt/fsmon-venv` | Cài từ `uv.lock` của repo: Feast (kèm offline store PostgreSQL), Evidently, fsmon |

Mỗi task trong DAG là một `ExternalPythonOperator` (`@task.external_python`, task `gate` dùng `@task.branch_external_python`):
Airflow chạy hàm của task bằng `$FSMON_PYTHON` (`/opt/fsmon-venv/bin/python`), hàm đó gọi thẳng `fsmon.tasks`.
Hai bộ phụ thuộc không bao giờ trộn nhau, và CLI `fsmon` gọi cùng các hàm trong `fsmon.tasks` nên chạy tay và chạy trong Airflow đi chung một đường code.
Mã nguồn được mount tại `/opt/project`; sửa code không cần build lại image, chỉ cần build lại khi `uv.lock` đổi.

```bash
make airflow          # build image, migrate DB, chạy api-server, scheduler, dag-processor
make airflow-backfill # backfill 30 snapshot: logical date 2026-10-28..2026-11-26 -> snapshot 2019-09-01..2019-09-30
make airflow-down
```

Giao diện: http://localhost:8080 (SimpleAuthManager, mọi người dùng là admin; chỉ dùng cho local).

Dữ liệu nằm trong PostgreSQL của Compose (`FSMON_DATA_DSN=postgresql://…@postgres:5432/fsmon`).
Giới hạn tài nguyên: `parallelism=4`, `max_active_runs_per_dag=1`;
WSL2 giới hạn bởi `.wslconfig` (máy này đang đặt khoảng 12 GB).
