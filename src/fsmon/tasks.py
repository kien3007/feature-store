"""
Điểm vào của từng bước pipeline, dùng chung cho:
  - Airflow: mỗi task trong dags/snapshot_pipeline.py là một ExternalPythonOperator
    chạy trong môi trường /opt/fsmon-venv và gọi một hàm ở đây
  - CLI: các lệnh `fsmon transform`, `fsmon audit`, ... cũng gọi các hàm ở đây

Mọi hàm nhận tham số đơn giản (chuỗi), tự đọc settings và mở kho metrics,
nên gọi từ đâu cũng được. Mốc snapshot truyền bằng một trong hai cách:
  snapshot_ts  = "2019-10-01"  (ngày dữ liệu, ưu tiên nếu có)
  logical_date = "2026-11-27"  (ngày chạy của Airflow, đổi sang ngày dữ liệu qua đồng hồ phát lại)
"""

import logging
import sys
import warnings

from fsmon import runner
from fsmon.config import load_settings, parse_snapshot_ts
from fsmon.store import MetricsStore


def hide_library_warnings() -> None:
    """Ẩn cảnh báo "deprecated" của thư viện bên ngoài (Evidently, Feast) cho đỡ rối màn hình."""
    warnings.filterwarnings("ignore", category=DeprecationWarning)
    warnings.filterwarnings("ignore", module=r"(evidently|litestar|feast)(\..*)?")


def setup_logging() -> None:
    """Cấu hình log và ẩn cảnh báo của thư viện bên ngoài."""
    hide_library_warnings()
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")  # in tiếng Việt không lỗi trên Windows
        except Exception:
            pass
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for library in ("feast", "urllib3", "evidently", "httpx", "sqlalchemy.engine"):
        logging.getLogger(library).setLevel(logging.WARNING)


def prepare(snapshot_ts=None, logical_date=None):
    """Đọc settings, mở kho metrics và chọn mốc snapshot. Trả về (settings, store, ts)."""
    setup_logging()
    settings = load_settings()
    store = MetricsStore(settings.dsn)
    if snapshot_ts:
        ts = parse_snapshot_ts(snapshot_ts)
    elif logical_date:
        ts = settings.snapshot_from_logical(logical_date)
    else:
        raise ValueError("cần snapshot_ts hoặc logical_date")
    return settings, store, ts


def transform(snapshot_ts=None, logical_date=None, trigger="manual", airflow_run_id=None) -> str:
    """Bước 1: tính feature. Trả về run_id."""
    settings, store, ts = prepare(snapshot_ts, logical_date)
    run_id = runner.step_transform(settings, store, ts, trigger=trigger, airflow_run_id=airflow_run_id)
    print(f"snapshot_ts={ts:%Y-%m-%d} run_id={run_id}")
    return run_id


def audit(snapshot_ts=None, logical_date=None) -> str:
    """Bước 2: chạy 14 check. Trả về quyết định: "pass", "warn" hoặc "fail"."""
    settings, store, ts = prepare(snapshot_ts, logical_date)
    decision = runner.step_audit(settings, store, ts)
    print(f"health={decision.health}")
    for reason in decision.reasons:
        print(f"  - {reason}")
    return decision.health


def decision(snapshot_ts=None, logical_date=None) -> str:
    """Đọc lại quyết định của cổng từ manifest."""
    settings, _, ts = prepare(snapshot_ts, logical_date)
    return runner.step_decision(settings, ts)


def quarantine(snapshot_ts=None, logical_date=None) -> None:
    """Bước 3a: chuyển snapshot bị chặn sang quarantine/."""
    settings, store, ts = prepare(snapshot_ts, logical_date)
    runner.step_quarantine(settings, store, ts)


def publish(snapshot_ts=None, logical_date=None) -> dict:
    """Bước 3b: ghi vào published/ và đẩy vào online store."""
    settings, store, ts = prepare(snapshot_ts, logical_date)
    result = runner.step_publish(settings, store, ts)
    print(result)
    return result


def verify(snapshot_ts=None, logical_date=None) -> bool:
    """Bước 3b (tiếp): kiểm tra online store. Trả về False nếu lệch quá ngưỡng."""
    settings, store, ts = prepare(snapshot_ts, logical_date)
    return runner.step_verify(settings, store, ts)


def report(snapshot_ts=None, logical_date=None) -> dict:
    """Bước 4: chốt lần chạy. Trả về thông tin lần chạy."""
    settings, store, ts = prepare(snapshot_ts, logical_date)
    run = runner.step_report(settings, store, ts)
    print(
        f"{run['snapshot_ts']:%Y-%m-%d} status={run['status']} health={run['health']} "
        f"duration={run['duration_s']:.1f}s report={run.get('report_url') or '-'}"
    )
    return run
