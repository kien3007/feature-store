"""
Điều phối một lần chạy pipeline cho một snapshot.

Thứ tự các bước (mỗi bước là một hàm step_... và cũng là một task trong Airflow):

    step_transform  -> tính feature, ghi vào các bảng staging
    step_audit      -> chạy 14 check, ghi metric, ra quyết định pass / warn / fail
    nếu fail:
        step_quarantine -> chuyển bảng của snapshot sang schema quarantine, cảnh báo
    nếu pass hoặc warn:
        step_publish    -> ghi vào bảng published, đẩy vào online store
        step_verify     -> kiểm tra online store trả đúng dữ liệu
    step_report     -> chốt thời gian chạy, trạng thái cuối, báo cáo Evidently,
                       xóa bảng staging nếu snapshot đã publish

run_snapshot() gọi lần lượt các bước trên. approve() là duyệt tay một snapshot bị chặn.

Quyết định pass / warn / fail luôn nằm ở file này; Grafana chỉ hiển thị.
"""

import logging
import os
import statistics
import subprocess
import time
import uuid
from datetime import datetime
from importlib.metadata import version

from fsmon import alert
from fsmon.checks import FAIL, INFO, WARN, CheckContext, grade, new_metric
from fsmon.checks.drift import drift_checks
from fsmon.checks.schema import key_duplicate_rate, schema_match
from fsmon.checks.values import value_checks
from fsmon.checks.volume import entity_coverage, freshness_lag, row_count
from fsmon.db import connect, execute, table_exists
from fsmon.publish import publish, remove_from_published, restore_online
from fsmon.store import Metric, utcnow
from fsmon.transform import manifest_area, read_manifest, transform, write_manifest

log = logging.getLogger(__name__)


# ============================================================================
# Quyết định của cổng
# ============================================================================


class Decision:
    """Kết quả của cổng chất lượng."""

    def __init__(self, health: str, reasons: list):
        self.health = health  # "pass", "warn" hoặc "fail"
        self.reasons = reasons  # danh sách lý do, mỗi lý do là một câu ngắn

    @property
    def reason(self) -> str:
        """Gộp các lý do thành một chuỗi (tối đa 20 lý do) để lưu vào cơ sở dữ liệu."""
        text = "; ".join(self.reasons[:20])
        if len(self.reasons) > 20:
            text += f"; (+{len(self.reasons) - 20} nữa)"
        return text


def describe_metric(metric: Metric) -> str:
    """Mô tả một metric vi phạm thành câu ngắn, ví dụ:
    'FAIL null_rate customer_activity_7d.amount_mean_7d=0.301 (ngưỡng 0.2)'"""
    if metric.status == FAIL:
        threshold = metric.fail_threshold
    else:
        threshold = metric.warn_threshold

    where = metric.feature_view
    if metric.feature:
        where += "." + metric.feature

    if metric.value is None:
        value_text = "null"
    else:
        value_text = f"{metric.value:.4g}"

    text = f"{metric.status.upper()} {metric.metric_name} {where}={value_text}"
    if threshold is not None:
        text += f" (ngưỡng {threshold:.4g})"
    return text


def decide(metrics: list) -> Decision:
    """
    Luật của cổng:
      - có ít nhất một check BLOCKER bị fail      -> fail  (chặn, không publish)
      - không có blocker fail nhưng có warn/fail khác -> warn (vẫn publish, kèm cảnh báo)
      - còn lại                                    -> pass
    """
    blocker_failures = []
    for metric in metrics:
        if metric.severity == "blocker" and metric.status == FAIL:
            blocker_failures.append(describe_metric(metric))
    if blocker_failures:
        return Decision("fail", blocker_failures)

    warnings = []
    for metric in metrics:
        if metric.status in (WARN, FAIL) and metric.severity != "info":
            warnings.append(describe_metric(metric))
    if warnings:
        return Decision("warn", warnings)

    return Decision("pass", [])


# ============================================================================
# Tiện ích nhỏ
# ============================================================================


def save_step_time(settings, snapshot_ts: datetime, step_name: str, seconds: float) -> None:
    """Ghi thời gian xử lý của một bước vào manifest (sau này cộng lại thành run_duration_s)."""
    manifest = read_manifest(settings, snapshot_ts)
    if "timings" not in manifest:
        manifest["timings"] = {}
    manifest["timings"][step_name] = round(seconds, 3)
    write_manifest(settings, snapshot_ts, manifest)


def git_sha(settings) -> str:
    """Mã commit git hiện tại (để biết lần chạy dùng phiên bản code nào)."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], cwd=settings.root, capture_output=True, text=True, check=True
        )
        return result.stdout.strip()
    except Exception:
        return os.environ.get("FSMON_GIT_SHA", "unknown")


def feast_version() -> str:
    try:
        return version("feast")
    except Exception:
        return "unknown"


def snapshot_area(settings, snapshot_ts: datetime) -> str:
    """Snapshot đang nằm ở đâu: "staging", hoặc "quarantine" nếu đã bị chặn."""
    area = manifest_area(settings, snapshot_ts)
    if area is None:
        raise FileNotFoundError(f"không tìm thấy snapshot {snapshot_ts:%Y-%m-%d} trong staging hay quarantine")
    return area


def current_run_id(settings, snapshot_ts: datetime) -> str:
    """run_id của lần chạy gần nhất cho snapshot này (đọc từ manifest)."""
    return read_manifest(settings, snapshot_ts)["run_id"]


def move_snapshot_tables(settings, snapshot_ts: datetime, to_area: str) -> None:
    """
    Chuyển các bảng của một snapshot giữa schema staging và quarantine
    (ALTER TABLE ... SET SCHEMA), rồi cập nhật vị trí trong manifest.
    Làm trong một transaction: hoặc chuyển hết, hoặc không chuyển gì.
    """
    if to_area == "quarantine":
        target_schema = settings.quarantine_schema
    else:
        target_schema = settings.staging_schema

    conn = connect(settings)
    with conn.transaction():
        for view in settings.views:
            if to_area == "quarantine":
                source = settings.staging_table(view, snapshot_ts)
                target = settings.quarantine_table(view, snapshot_ts)
            else:
                source = settings.quarantine_table(view, snapshot_ts)
                target = settings.staging_table(view, snapshot_ts)
            execute(conn, f"DROP TABLE IF EXISTS {target}")  # xóa bản cũ của cùng mốc (nếu có)
            if table_exists(conn, source):
                execute(conn, f"ALTER TABLE {source} SET SCHEMA {target_schema}")
    conn.close()

    manifest = read_manifest(settings, snapshot_ts)
    write_manifest(settings, snapshot_ts, manifest, area=to_area)


def drop_staging_tables(settings, snapshot_ts: datetime) -> None:
    """
    Xóa các bảng staging của một snapshot đã publish xong: dữ liệu đã nằm trong bảng published,
    giữ lại chỉ làm schema staging phình ra mỗi ngày. Manifest vẫn được giữ.
    """
    conn = connect(settings)
    for view in settings.views:
        execute(conn, f"DROP TABLE IF EXISTS {settings.staging_table(view, snapshot_ts)}")
    conn.close()


# ============================================================================
# Bước 1: TRANSFORM
# ============================================================================


def step_transform(settings, store, snapshot_ts: datetime, trigger: str = "manual", airflow_run_id=None) -> str:
    """Tạo một lần chạy mới trong kho metrics rồi tính feature. Trả về run_id."""
    run_id = uuid.uuid4().hex  # mã ngẫu nhiên, duy nhất cho mỗi lần chạy
    store.create_run(
        run_id,
        snapshot_ts,
        trigger=trigger,
        git_sha=git_sha(settings),
        feast_version=feast_version(),
        airflow_run_id=airflow_run_id,
    )

    start = time.perf_counter()
    try:
        transform(settings, snapshot_ts, run_id=run_id)
    except Exception as error:
        store.update_run(run_id, status="failed", reason=f"transform lỗi: {error}", finished_at=utcnow())
        raise
    save_step_time(settings, snapshot_ts, "transform", time.perf_counter() - start)
    return run_id


# ============================================================================
# Bước 2: AUDIT
# ============================================================================


def check_one_view(ctx: CheckContext) -> list:
    """Chạy tất cả các check cho một feature view, theo thứ tự."""
    metrics = []
    metrics += schema_match(ctx)  # phải chạy đầu tiên: nó xác định cột nào dùng được
    metrics += key_duplicate_rate(ctx)
    metrics += row_count(ctx)
    metrics += entity_coverage(ctx)
    metrics += freshness_lag(ctx)
    metrics += value_checks(ctx)
    metrics += drift_checks(ctx)
    return metrics


def step_audit(settings, store, snapshot_ts: datetime) -> Decision:
    """Chạy mọi check trên staging, ghi metric vào kho, ra quyết định của cổng."""
    start = time.perf_counter()
    manifest = read_manifest(settings, snapshot_ts)
    run_id = manifest["run_id"]

    # 1. Baseline = tối đa 7 snapshot đã publish trước mốc này
    baseline = store.published_runs(before=snapshot_ts, limit=settings.baseline_window)

    # 2. Chạy check cho từng view
    conn = connect(settings)
    all_metrics = []
    for view in settings.views:
        ctx = CheckContext(
            settings=settings,
            store=store,
            conn=conn,
            view=view,
            snapshot_ts=snapshot_ts,
            table=settings.staging_table(view, snapshot_ts),
            manifest=manifest,
            baseline_runs=baseline,
        )
        if not table_exists(conn, ctx.table):
            all_metrics.append(new_metric(ctx, "schema", "schema_match", None, FAIL, detail="thiếu file staging"))
            continue
        all_metrics += check_one_view(ctx)
    conn.close()

    # 3. Ra quyết định và lưu kết quả vào kho metrics
    decision = decide(all_metrics)
    store.write_metrics(run_id, snapshot_ts, all_metrics)

    total_rows = 0
    for metric in all_metrics:
        if metric.metric_name == "row_count":
            total_rows += int(metric.value or 0)

    store.update_run(
        run_id,
        status="audited",
        health=decision.health,
        gate_decided_at=utcnow(),
        reason=decision.reason or None,
        row_count=total_rows,
    )

    # 4. Ghi quyết định vào manifest (task "gate" của Airflow đọc từ đây)
    baseline_dates = []
    for run in baseline:
        baseline_dates.append(f"{run['snapshot_ts']:%Y-%m-%d}")
    manifest["gate"] = {"health": decision.health, "reasons": decision.reasons, "baseline": baseline_dates}
    if "timings" not in manifest:
        manifest["timings"] = {}
    manifest["timings"]["audit"] = round(time.perf_counter() - start, 3)
    write_manifest(settings, snapshot_ts, manifest)

    log.info("audit %s: %s %s", f"{snapshot_ts:%Y-%m-%d}", decision.health, decision.reason)
    return decision


def step_decision(settings, snapshot_ts: datetime) -> str:
    """Đọc lại quyết định của cổng ("pass", "warn" hoặc "fail") từ manifest."""
    manifest = read_manifest(settings, snapshot_ts)
    return manifest["gate"]["health"]


# ============================================================================
# Bước 3a: QUARANTINE (khi cổng fail)
# ============================================================================


def step_quarantine(settings, store, snapshot_ts: datetime, status: str = "quarantined") -> None:
    """Chuyển các bảng của snapshot từ staging sang quarantine (giữ nguyên để điều tra) và ghi cảnh báo."""
    manifest = read_manifest(settings, snapshot_ts)
    move_snapshot_tables(settings, snapshot_ts, to_area="quarantine")

    store.update_run(manifest["run_id"], status=status)

    gate = manifest.get("gate", {})
    if status == "quarantined":
        event = "snapshot_quarantined"
    else:
        event = status
    alert.emit(
        settings,
        "critical",
        event,
        snapshot_ts,
        manifest["run_id"],
        health=gate.get("health"),
        reason="; ".join(gate.get("reasons", [])[:10]),
    )


# ============================================================================
# Bước 3b: PUBLISH và VERIFY (khi cổng pass hoặc warn)
# ============================================================================


def step_publish(settings, store, snapshot_ts: datetime) -> dict:
    """Publish snapshot. Nếu publish lỗi giữa chừng thì gỡ ra và khôi phục online store."""
    run_id = read_manifest(settings, snapshot_ts)["run_id"]

    run = store.get_run(run_id)
    if run["health"] == "fail":
        raise RuntimeError(f"snapshot {snapshot_ts:%Y-%m-%d} fail ở cổng, không được publish (dùng approve)")

    start = time.perf_counter()
    try:
        result = publish(settings, store, snapshot_ts, run_id)
    except Exception as error:
        handle_failed_after_gate(settings, store, snapshot_ts, run_id, f"publish lỗi: {error}")
        raise
    save_step_time(settings, snapshot_ts, "publish", time.perf_counter() - start)
    return result


def step_verify(settings, store, snapshot_ts: datetime) -> bool:
    """
    Kiểm tra online store sau khi publish. Trả về False nếu lệch quá ngưỡng
    (khi đó snapshot đã bị gỡ ra và online store đã được khôi phục).
    """
    from fsmon.verify_online import verify  # import trong hàm vì module này nạp Feast, khá nặng

    run_id = current_run_id(settings, snapshot_ts)
    start = time.perf_counter()
    try:
        metrics, ok = verify(settings, store, run_id, snapshot_ts)
    except Exception as error:
        handle_failed_after_gate(settings, store, snapshot_ts, run_id, f"verify lỗi: {error}")
        raise

    store.write_metrics(run_id, snapshot_ts, metrics)
    save_step_time(settings, snapshot_ts, "verify", time.perf_counter() - start)

    if not ok:
        failures = []
        for metric in metrics:
            if metric.status == FAIL:
                failures.append(describe_metric(metric))
        handle_failed_after_gate(settings, store, snapshot_ts, run_id, "online/offline lệch: " + "; ".join(failures))
        return False

    # Verify có cảnh báo nhẹ (khớp dưới 99,9%) thì nâng trạng thái pass thành warn
    warnings = []
    for metric in metrics:
        if metric.status == WARN:
            warnings.append(describe_metric(metric))
    run = store.get_run(run_id)
    if run["health"] == "pass" and warnings:
        store.update_run(run_id, health="warn", reason="; ".join(warnings))
    return True


def handle_failed_after_gate(settings, store, snapshot_ts: datetime, run_id: str, reason: str) -> None:
    """
    Snapshot đã qua cổng nhưng hỏng ở bước publish hoặc verify:
      1. đánh dấu run là failed_after_gate
      2. gỡ snapshot khỏi bảng published
      3. chuyển bảng staging sang quarantine
      4. dựng lại online store từ snapshot tốt gần nhất
      5. ghi cảnh báo
    """
    log.error("failed_after_gate %s: %s", f"{snapshot_ts:%Y-%m-%d}", reason)
    store.update_run(run_id, status="failed_after_gate", health="fail", materialized=False, reason=reason)
    try:
        remove_from_published(settings, snapshot_ts)
        if manifest_area(settings, snapshot_ts) == "staging":
            step_quarantine(settings, store, snapshot_ts, status="failed_after_gate")

        restored = restore_online(settings, store)
        if restored:
            reason += f"; online khôi phục về {restored:%Y-%m-%d}"
        else:
            reason += "; không có snapshot tốt để khôi phục"
        store.update_run(run_id, reason=reason)
    finally:
        alert.emit(settings, "critical", "failed_after_gate", snapshot_ts, run_id, reason=reason)


# ============================================================================
# Bước 4: REPORT
# ============================================================================


def environment_of(trigger: str | None) -> str:
    """Lần chạy diễn ra ở đâu: "airflow" (trong container) hay "local" (chạy tay, backfill, test)."""
    if trigger == "airflow":
        return "airflow"
    return "local"


def make_duration_metric(settings, store, snapshot_ts, run, timings: dict, wall_seconds: float) -> Metric:
    """
    Metric run_duration_s: tổng thời gian xử lý các bước (không tính thời gian chờ của Airflow).

    Chỉ so với các lần chạy CÙNG MÔI TRƯỜNG, vì chạy trong container chậm hơn chạy trực tiếp
    nhiều lần (đọc file qua thư mục mount). Cảnh báo khi vượt max(2 × trung vị, 10 giây).
    """
    if timings:
        processing_seconds = round(sum(timings.values()), 3)
    else:
        processing_seconds = wall_seconds
    cfg = settings.check_cfg("run_duration_s")
    environment = environment_of(run.get("trigger"))

    # Lấy các lần publish trước đó cùng môi trường (tối đa 7)
    previous_run_ids = []
    for previous in store.published_runs(before=snapshot_ts, limit=10 * settings.baseline_window):
        if environment_of(previous.get("trigger")) == environment:
            previous_run_ids.append(previous["run_id"])
    previous_run_ids = previous_run_ids[: settings.baseline_window]
    previous_durations = store.metric_values(previous_run_ids, "__run__", "run_duration_s")

    step_text = "; ".join(f"{step}={seconds:.2f}s" for step, seconds in timings.items())

    if len(previous_durations) < settings.baseline_min:
        # Chưa đủ lịch sử để so
        return Metric(
            feature_view="__run__",
            feature=None,
            check_name="ops",
            metric_name="run_duration_s",
            value=processing_seconds,
            status=INFO,
            severity=cfg["severity"],
            baseline_ref=f"baseline_incomplete(n={len(previous_durations)})",
            detail=f"wall={wall_seconds:.1f}s; {step_text}",
        )

    median = statistics.median(previous_durations)
    warn_threshold = max(cfg["warn_ratio"] * median, float(cfg.get("min_warn_s", 0)))
    return Metric(
        feature_view="__run__",
        feature=None,
        check_name="ops",
        metric_name="run_duration_s",
        value=processing_seconds,
        status=grade(processing_seconds, warn=warn_threshold),
        severity=cfg["severity"],
        warn_threshold=warn_threshold,
        fail_threshold=None,
        baseline_ref=f"median_{len(previous_durations)}:{environment}",
        detail=f"median={median:.2f}s; wall={wall_seconds:.1f}s; {step_text}",
    )


def step_report(settings, store, snapshot_ts: datetime) -> dict:
    """Bước cuối: ghi thời gian chạy, chốt trạng thái, sinh báo cáo Evidently nếu warn/fail, cảnh báo."""
    from fsmon.report import build_reports  # import trong hàm vì Evidently nạp khá lâu

    area = snapshot_area(settings, snapshot_ts)
    manifest = read_manifest(settings, snapshot_ts)
    run_id = manifest["run_id"]
    run = store.get_run(run_id)

    # 1. Thời gian chạy
    finished = utcnow()
    wall_seconds = (finished - run["started_at"]).total_seconds()  # tính cả thời gian chờ
    timings = manifest.get("timings", {})
    duration_metric = make_duration_metric(settings, store, snapshot_ts, run, timings, wall_seconds)
    store.write_metrics(run_id, snapshot_ts, [duration_metric])

    # 2. Chốt trạng thái: chạy quá lâu thì pass thành warn
    health = run["health"]
    reason = run.get("reason")
    if duration_metric.status == WARN and health == "pass":
        health = "warn"
        reason = describe_metric(duration_metric)

    updates = {"finished_at": finished, "duration_s": wall_seconds, "health": health, "reason": reason}
    if run["status"] in ("running", "audited"):
        # Không đi tới được publish hay quarantine: lần chạy dừng giữa chừng
        updates["status"] = "failed"
    store.update_run(run_id, **updates)
    run = store.get_run(run_id)

    # 3. Báo cáo Evidently cho snapshot warn hoặc fail
    if run["health"] in ("warn", "fail"):
        try:
            report_url = build_reports(settings, store, run, area)
            store.update_run(run_id, report_url=report_url)
            run["report_url"] = report_url
        except Exception as error:
            log.warning("không sinh được báo cáo: %s", error)

    # 4. Snapshot đã publish: bảng staging không còn cần nữa
    if run["status"] == "published":
        drop_staging_tables(settings, snapshot_ts)

    # 5. Cảnh báo khi publish kèm warn (snapshot bị chặn đã được cảnh báo ở bước quarantine)
    if run["status"] == "published" and run["health"] == "warn":
        alert.emit(
            settings,
            "warning",
            "snapshot_published_with_warnings",
            snapshot_ts,
            run_id,
            reason=run.get("reason"),
            report_url=run.get("report_url"),
        )
    return run


# ============================================================================
# Duyệt tay và chạy trọn chuỗi
# ============================================================================


def approve(settings, store, snapshot_ts: datetime, reason: str, by: str) -> dict:
    """Duyệt tay: publish một snapshot đang bị quarantine và lưu người duyệt, lý do."""
    if manifest_area(settings, snapshot_ts) != "quarantine":
        raise FileNotFoundError(f"snapshot {snapshot_ts:%Y-%m-%d} không nằm trong quarantine")
    run_id = read_manifest(settings, snapshot_ts)["run_id"]

    # 1. Chuyển các bảng của snapshot từ quarantine về staging
    move_snapshot_tables(settings, snapshot_ts, to_area="staging")

    # 2. Ghi người duyệt rồi publish và verify như bình thường
    store.update_run(run_id, approved_by=by, approval_reason=reason, approved_at=utcnow())
    result = publish(settings, store, snapshot_ts, run_id)
    if step_verify(settings, store, snapshot_ts):
        drop_staging_tables(settings, snapshot_ts)
    alert.emit(settings, "warning", "snapshot_approved", snapshot_ts, run_id, by=by, reason=reason)

    result["run"] = store.get_run(run_id)
    return result


def run_snapshot(
    settings,
    store,
    snapshot_ts: datetime,
    trigger: str = "manual",
    fault=None,
    fault_view=None,
    fault_feature=None,
) -> dict:
    """
    Chạy trọn chuỗi cho một snapshot: transform -> audit -> publish+verify hoặc quarantine -> report.
    fault: tên lỗi muốn tiêm vào sau transform (chỉ dùng khi demo).
    Trả về thông tin lần chạy (dict).
    """
    step_transform(settings, store, snapshot_ts, trigger=trigger)

    if fault:
        from fsmon.faults import inject

        inject(settings, store, snapshot_ts, fault, view=fault_view, feature=fault_feature)

    decision = step_audit(settings, store, snapshot_ts)
    if decision.health == "fail":
        step_quarantine(settings, store, snapshot_ts)
    else:
        step_publish(settings, store, snapshot_ts)
        step_verify(settings, store, snapshot_ts)

    return step_report(settings, store, snapshot_ts)
