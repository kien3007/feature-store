"""
DAG snapshot_pipeline: chạy pipeline feature store mỗi ngày.

    transform -> audit -> gate ─┬─ publish -> verify ─┐
                                └─ quarantine ────────┴─ report

Airflow và pipeline dùng hai môi trường Python khác nhau (để Feast, Evidently không
xung đột thư viện với Airflow). Mỗi task là một ExternalPythonOperator: Airflow chạy
hàm của task bằng Python của môi trường pipeline (/opt/fsmon-venv), và hàm đó gọi
thẳng một hàm trong fsmon.tasks.

Lưu ý khi viết hàm cho ExternalPythonOperator: hàm được chạy ở một tiến trình Python
khác, nên phải tự import bên trong hàm và chỉ nhận tham số đơn giản (chuỗi).

Mốc snapshot: mặc định lấy logical date của lần chạy, đổi sang ngày dữ liệu qua
đồng hồ phát lại trong config/pipeline.yaml. Muốn chạy một mốc cụ thể:
trigger DAG với conf {"snapshot_ts": "2019-10-05"}.
"""

import os
from datetime import datetime, timedelta

from airflow.sdk import DAG, Param, task
from airflow.task.trigger_rule import TriggerRule

# Python của môi trường pipeline (có Feast, DuckDB, Evidently, fsmon)
FSMON_PYTHON = os.environ.get("FSMON_PYTHON", "/opt/fsmon-venv/bin/python")

# Hai tham số mốc thời gian, Airflow điền giá trị vào lúc chạy (Jinja template)
SNAPSHOT_TS = "{{ params.snapshot_ts or '' }}"
LOGICAL_DATE = "{{ (dag_run.logical_date or dag_run.run_after).strftime('%Y-%m-%d') }}"
RUN_ID = "{{ run_id }}"


@task.external_python(task_id="transform", python=FSMON_PYTHON, expect_airflow=False)
def transform(snapshot_ts: str, logical_date: str, airflow_run_id: str):
    from fsmon import tasks

    tasks.transform(snapshot_ts or None, logical_date, trigger="airflow", airflow_run_id=airflow_run_id)


@task.external_python(task_id="audit", python=FSMON_PYTHON, expect_airflow=False)
def audit(snapshot_ts: str, logical_date: str):
    from fsmon import tasks

    tasks.audit(snapshot_ts or None, logical_date)


@task.branch_external_python(task_id="gate", python=FSMON_PYTHON, expect_airflow=False)
def gate(snapshot_ts: str, logical_date: str):
    """Rẽ nhánh theo quyết định runner.py đã ghi; trả về id của task chạy tiếp."""
    from fsmon import tasks

    if tasks.decision(snapshot_ts or None, logical_date) == "fail":
        return "quarantine"
    return "publish"


@task.external_python(task_id="publish", python=FSMON_PYTHON, expect_airflow=False)
def publish(snapshot_ts: str, logical_date: str):
    from fsmon import tasks

    tasks.publish(snapshot_ts or None, logical_date)


@task.external_python(task_id="verify", python=FSMON_PYTHON, expect_airflow=False)
def verify(snapshot_ts: str, logical_date: str):
    from fsmon import tasks

    if not tasks.verify(snapshot_ts or None, logical_date):
        # snapshot đã được gỡ và online store đã khôi phục; báo đỏ task để người vận hành biết
        raise RuntimeError("online store lệch published/ quá ngưỡng (failed_after_gate)")


@task.external_python(task_id="quarantine", python=FSMON_PYTHON, expect_airflow=False)
def quarantine(snapshot_ts: str, logical_date: str):
    from fsmon import tasks

    tasks.quarantine(snapshot_ts or None, logical_date)


@task.external_python(task_id="report", python=FSMON_PYTHON, expect_airflow=False, trigger_rule=TriggerRule.ALL_DONE)
def report(snapshot_ts: str, logical_date: str):
    """Luôn chạy (ALL_DONE) để chốt lần chạy, kể cả khi bước trước lỗi."""
    from fsmon import tasks

    run = tasks.report(snapshot_ts or None, logical_date)
    # Bị quarantine là kết quả bình thường của cổng; chỉ lỗi vận hành mới báo đỏ
    if run["status"] in ("failed", "failed_after_gate"):
        raise RuntimeError(f"lần chạy kết thúc với trạng thái {run['status']}")


with DAG(
    dag_id="snapshot_pipeline",
    description="Snapshot feature hằng ngày với cổng chất lượng (write-audit-publish)",
    schedule="@daily",
    start_date=datetime(2026, 10, 1),
    catchup=False,
    max_active_runs=1,  # publish đúng thứ tự thời gian; backfill không chạy song song
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=30)},
    params={"snapshot_ts": Param(None, type=["null", "string"], description="Ghi đè snapshot_ts (YYYY-MM-DD)")},
    tags=["feature-store", "fsmon"],
) as dag:
    step_transform = transform(SNAPSHOT_TS, LOGICAL_DATE, RUN_ID)
    step_audit = audit(SNAPSHOT_TS, LOGICAL_DATE)
    step_gate = gate(SNAPSHOT_TS, LOGICAL_DATE)
    step_publish = publish(SNAPSHOT_TS, LOGICAL_DATE)
    step_verify = verify(SNAPSHOT_TS, LOGICAL_DATE)
    step_quarantine = quarantine(SNAPSHOT_TS, LOGICAL_DATE)
    step_report = report(SNAPSHOT_TS, LOGICAL_DATE)

    step_transform >> step_audit >> step_gate >> [step_publish, step_quarantine]
    step_publish >> step_verify >> step_report
    step_quarantine >> step_report
