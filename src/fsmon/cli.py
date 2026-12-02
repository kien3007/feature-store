"""
Lệnh dòng lệnh `fsmon`.

Mỗi hàm có @app.command() là một lệnh, ví dụ:
    fsmon transform --snapshot-ts 2019-10-01
    fsmon run --snapshot-ts 2019-10-01
Các lệnh từng bước (transform, audit, publish...) gọi cùng các hàm trong fsmon.tasks
mà DAG Airflow gọi, nên chạy tay và chạy trong Airflow đi chung một đường code.

Chọn mốc snapshot bằng một trong hai cách:
    --snapshot-ts YYYY-MM-DD   ngày dữ liệu (2019)
    --logical-date YYYY-MM-DD  ngày chạy của Airflow (2026), đổi sang ngày dữ liệu qua đồng hồ phát lại
"""

import json
from datetime import timedelta

import typer

from fsmon import tasks
from fsmon.config import load_settings, parse_snapshot_ts
from fsmon.store import MetricsStore

app = typer.Typer(add_completion=False, no_args_is_help=True, help="Feature store monitor: transform, audit, publish.")

# Hai tùy chọn dùng chung cho nhiều lệnh
SNAPSHOT_OPTION = typer.Option(None, "--snapshot-ts", "-s", help="snapshot_ts (YYYY-MM-DD, thời gian dữ liệu)")
LOGICAL_DATE_OPTION = typer.Option(None, "--logical-date", "-l", help="logical date Airflow (YYYY-MM-DD)")


# ============================================================================
# Hàm hỗ trợ
# ============================================================================


def start_command():
    """Chuẩn bị trước mỗi lệnh: cấu hình log, đọc settings."""
    tasks.setup_logging()
    return load_settings()


def open_store(settings) -> MetricsStore:
    """Mở kết nối tới kho metrics."""
    return MetricsStore(settings.dsn)


def print_run(run: dict) -> None:
    """In một dòng tóm tắt một lần chạy."""
    if run.get("duration_s"):
        duration = f"{run['duration_s']:.1f}s"
    else:
        duration = "-"
    extra = ""
    if run.get("fault"):
        extra += f" fault={run['fault']}"
    if run.get("approved_by"):
        extra += f" approved_by={run['approved_by']}"

    typer.echo(
        f"{run['snapshot_ts']:%Y-%m-%d} {run['status']:<18} {str(run.get('health')):<5} {duration:>7} "
        f"{run['run_id'][:8]}{extra}"
    )
    if run.get("reason") and run.get("health") != "pass":
        typer.echo(f"    {run['reason'][:300]}")


# ============================================================================
# Các lệnh
# ============================================================================


@app.command("init-db")
def init_db():
    """Tạo bảng metrics (snapshot_runs, snapshot_metrics) và 4 schema dữ liệu nếu chưa có."""
    from fsmon.db import connect, create_schemas

    settings = start_command()
    open_store(settings).init_schema()
    conn = connect(settings)
    create_schemas(settings, conn)
    conn.close()
    typer.echo(f"ok: {settings.dsn.split('@')[-1]}")


@app.command("reset-data")
def reset_data(yes: bool = typer.Option(False, "--yes", help="xác nhận xóa")):
    """
    Xóa toàn bộ feature: schema staging, published, quarantine, online store và registry Feast.
    Giữ nguyên dữ liệu gốc (schema raw) và kho metrics.
    """
    from fsmon.db import connect, create_schemas, execute

    if not yes:
        raise typer.BadParameter("lệnh này xóa dữ liệu; chạy lại với --yes để xác nhận")
    settings = start_command()
    conn = connect(settings)
    for schema in (settings.staging_schema, settings.published_schema, settings.quarantine_schema):
        execute(conn, f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    create_schemas(settings, conn)
    conn.close()
    for file_name in ("online_store.db", "registry.db", ".feast_applied.sha256"):
        (settings.data_dir / file_name).unlink(missing_ok=True)
    typer.echo("đã xóa staging, published, quarantine, online store và registry")


@app.command()
def ingest(labels: bool = typer.Option(False, help="nạp cả train_fraud_labels.json")):
    """Nạp file gốc (CSV, JSON) vào schema raw trong PostgreSQL."""
    from fsmon.ingest import ingest as run_ingest

    settings = start_command()
    row_counts = run_ingest(settings, with_labels=labels)
    typer.echo(json.dumps(row_counts, indent=2))


# ---- Các lệnh từng bước: gọi đúng hàm mà Airflow gọi (fsmon.tasks) ----


@app.command()
def transform(
    snapshot_ts: str | None = SNAPSHOT_OPTION,
    logical_date: str | None = LOGICAL_DATE_OPTION,
    trigger: str = "manual",
    airflow_run_id: str | None = None,
):
    """raw -> staging cho một snapshot_ts; tạo run mới."""
    tasks.transform(snapshot_ts, logical_date, trigger=trigger, airflow_run_id=airflow_run_id)


@app.command()
def audit(snapshot_ts: str | None = SNAPSHOT_OPTION, logical_date: str | None = LOGICAL_DATE_OPTION):
    """Chạy mọi check trên staging, ghi metrics, ra quyết định cổng."""
    tasks.audit(snapshot_ts, logical_date)


@app.command()
def decision(snapshot_ts: str | None = SNAPSHOT_OPTION, logical_date: str | None = LOGICAL_DATE_OPTION):
    """In quyết định cổng (pass | warn | fail) của lần audit gần nhất."""
    typer.echo(tasks.decision(snapshot_ts, logical_date))


@app.command()
def quarantine(snapshot_ts: str | None = SNAPSHOT_OPTION, logical_date: str | None = LOGICAL_DATE_OPTION):
    """Chuyển snapshot từ staging sang quarantine và cảnh báo."""
    tasks.quarantine(snapshot_ts, logical_date)


@app.command()
def publish(snapshot_ts: str | None = SNAPSHOT_OPTION, logical_date: str | None = LOGICAL_DATE_OPTION):
    """staging -> published, feast apply nếu cần, materialize."""
    tasks.publish(snapshot_ts, logical_date)


@app.command()
def verify(snapshot_ts: str | None = SNAPSHOT_OPTION, logical_date: str | None = LOGICAL_DATE_OPTION):
    """So khớp online store với published; lệch quá ngưỡng thì khôi phục và thoát mã 1."""
    if not tasks.verify(snapshot_ts, logical_date):
        raise typer.Exit(1)


@app.command()
def report(snapshot_ts: str | None = SNAPSHOT_OPTION, logical_date: str | None = LOGICAL_DATE_OPTION):
    """Chốt run: thời gian chạy, trạng thái cuối, báo cáo Evidently nếu warn/fail."""
    run = tasks.report(snapshot_ts, logical_date)
    # Bị quarantine là kết quả bình thường của cổng; chỉ lỗi vận hành mới thoát mã lỗi
    if run["status"] in ("failed", "failed_after_gate"):
        raise typer.Exit(1)


# ---- Các lệnh khác ----


@app.command()
def run(
    snapshot_ts: str | None = SNAPSHOT_OPTION,
    logical_date: str | None = LOGICAL_DATE_OPTION,
    fault: str | None = typer.Option(None, help="tiêm lỗi trước audit (demo)"),
    fault_view: str | None = None,
    fault_feature: str | None = None,
    trigger: str = "manual",
):
    """Trọn chuỗi cho một snapshot: transform -> audit -> publish/quarantine -> report."""
    from fsmon.runner import run_snapshot

    settings, store, ts = tasks.prepare(snapshot_ts, logical_date)
    result = run_snapshot(
        settings,
        store,
        ts,
        trigger=trigger,
        fault=fault,
        fault_view=fault_view,
        fault_feature=fault_feature,
    )
    print_run(result)
    if result["status"] not in ("published", "quarantined"):
        raise typer.Exit(1)


@app.command()
def backfill(
    start: str = typer.Option(..., help="snapshot_ts đầu (YYYY-MM-DD)"),
    end: str = typer.Option(..., help="snapshot_ts cuối, tính cả mốc này"),
    trigger: str = "backfill",
):
    """Chạy lần lượt từng ngày trong một khoảng, không cần Airflow."""
    from fsmon.runner import run_snapshot

    settings = start_command()
    store = open_store(settings)
    day = parse_snapshot_ts(start)
    last_day = parse_snapshot_ts(end)
    while day <= last_day:
        result = run_snapshot(settings, store, day, trigger=trigger)
        print_run(result)
        day += timedelta(days=1)


@app.command()
def approve(
    snapshot_ts: str = typer.Option(..., "--snapshot-ts", "-s"),
    reason: str = typer.Option(..., help="lý do duyệt tay"),
    by: str = typer.Option("operator", help="người duyệt"),
):
    """Publish một snapshot đang quarantine và lưu lý do vào snapshot_runs."""
    from fsmon.runner import approve as run_approve

    settings = start_command()
    result = run_approve(settings, open_store(settings), parse_snapshot_ts(snapshot_ts), reason=reason, by=by)
    print_run(result["run"])
    typer.echo(f"materialized={result['materialized']}")


@app.command()
def restore():
    """Dựng lại online store từ snapshot đã publish gần nhất."""
    from fsmon.publish import restore_online

    settings = start_command()
    restored = restore_online(settings, open_store(settings))
    if restored:
        typer.echo(f"online store = {restored:%Y-%m-%d}")
    else:
        typer.echo("không có snapshot để khôi phục")


@app.command("inject-fault")
def inject_fault(
    fault: str,
    snapshot_ts: str | None = SNAPSHOT_OPTION,
    logical_date: str | None = LOGICAL_DATE_OPTION,
    view: str | None = None,
    feature: str | None = None,
):
    """Tiêm lỗi vào snapshot đang ở staging (chạy sau transform, trước audit)."""
    from fsmon.faults import inject

    settings, store, ts = tasks.prepare(snapshot_ts, logical_date)
    label = inject(settings, store, ts, fault, view=view, feature=feature)
    typer.echo(label)


@app.command()
def status(limit: int = 15):
    """Các run gần nhất và snapshot đang phục vụ online."""
    settings = start_command()
    store = open_store(settings)
    serving = store.serving_snapshot()
    if serving:
        typer.echo(f"online đang phục vụ: {serving:%Y-%m-%d}")
    else:
        typer.echo("online: trống")
    for one_run in store.runs(limit):
        print_run(one_run)


@app.command("snapshot-for")
def snapshot_for(logical_date: str):
    """In snapshot_ts tương ứng một logical date (đồng hồ phát lại)."""
    settings = load_settings()
    typer.echo(f"{settings.snapshot_from_logical(logical_date):%Y-%m-%d}")


def main():
    app()


if __name__ == "__main__":
    main()
