"""
Check về khối lượng và độ tươi của dữ liệu:
  - row_count        : số dòng (chỉ ghi nhận)
  - row_count_change : số dòng thay đổi bao nhiêu % so với baseline   (tương đối)
  - entity_coverage  : bao nhiêu % khách của snapshot trước vẫn còn    (tương đối)
  - freshness_lag    : giao dịch mới nhất cách mốc snapshot bao nhiêu giờ
"""

from datetime import datetime

from fsmon.checks import FAIL, INFO, grade, new_metric
from fsmon.db import sql_path


def row_count(ctx) -> list:
    """Đếm số dòng, rồi so với trung vị số dòng của các snapshot baseline."""
    rows = ctx.con.execute(f"SELECT count(*) FROM {ctx.staging_table()}").fetchone()[0]
    metrics = [new_metric(ctx, "volume", "row_count", rows, INFO)]

    cfg = ctx.cfg("row_count_change")
    baseline_rows = ctx.store.baseline_median(ctx.baseline_run_ids, ctx.view, "row_count")

    if not baseline_rows:
        # Chưa có baseline để so
        metrics.append(
            new_metric(
                ctx,
                "volume",
                "row_count_change",
                None,
                INFO,
                warn=cfg["warn"],
                fail=cfg["fail"],
                relative=True,
                detail="no baseline",
            )
        )
        return metrics

    # % thay đổi so với baseline, ví dụ 0.25 nghĩa là lệch 25%
    change = abs(rows - baseline_rows) / baseline_rows
    status = grade(change, cfg["warn"], cfg["fail"])
    metrics.append(
        new_metric(
            ctx,
            "volume",
            "row_count_change",
            change,
            status,
            warn=cfg["warn"],
            fail=cfg["fail"],
            relative=True,
            detail=f"rows={rows}; baseline_median={baseline_rows:g}",
        )
    )
    return metrics


def entity_coverage(ctx) -> list:
    """
    Trong số khách có ở snapshot đã publish ngay trước đó, bao nhiêu % vẫn còn ở snapshot này.
    Tụt mạnh nghĩa là dữ liệu bị mất khách hàng.
    """
    cfg = ctx.cfg("entity_coverage")

    can_check = "client_id" in ctx.usable and ctx.baseline_runs and ctx.published_path.exists()
    if not can_check:
        return [
            new_metric(
                ctx,
                "volume",
                "entity_coverage",
                None,
                INFO,
                warn=cfg["warn"],
                fail=cfg["fail"],
                relative=True,
                detail="no previous snapshot",
            )
        ]

    previous_ts = ctx.baseline_runs[0]["snapshot_ts"]  # snapshot đã publish gần nhất
    previous_count, kept_count = ctx.con.execute(
        f"""
        WITH previous_clients AS (
            SELECT DISTINCT client_id
            FROM read_parquet({sql_path(ctx.published_path)}, hive_partitioning=false)
            WHERE event_timestamp = TIMESTAMPTZ '{previous_ts:%Y-%m-%d %H:%M:%S}+00'
        ),
        current_clients AS (
            SELECT DISTINCT client_id FROM {ctx.staging_table()}
        )
        SELECT
            (SELECT count(*) FROM previous_clients),
            (SELECT count(*) FROM previous_clients JOIN current_clients USING (client_id))
        """
    ).fetchone()

    if not previous_count:
        return [
            new_metric(ctx, "volume", "entity_coverage", None, INFO, relative=True, detail="previous snapshot empty")
        ]

    coverage = kept_count / previous_count
    status = grade(coverage, cfg["warn"], cfg["fail"], lower_is_worse=True)
    return [
        new_metric(
            ctx,
            "volume",
            "entity_coverage",
            coverage,
            status,
            warn=cfg["warn"],
            fail=cfg["fail"],
            relative=True,
            detail=f"kept={kept_count}/{previous_count} vs {previous_ts:%Y-%m-%d}",
        )
    ]


def freshness_lag(ctx) -> list:
    """
    Độ tươi của nguồn: snapshot_ts trừ thời điểm giao dịch mới nhất, tính bằng giờ.
    Nguồn ngừng cập nhật thì con số này tăng dần.
    Chỉ đo với view có `freshness: true` trong checks.yaml (view hồ sơ khách hàng thì không).
    """
    if not ctx.contract.get("freshness"):
        return []

    cfg = ctx.cfg("freshness_lag")
    period_hours = ctx.settings.period.total_seconds() / 3600  # 24 giờ
    warn_hours = cfg["warn_periods"] * period_hours  # 1 chu kỳ
    fail_hours = cfg["fail_periods"] * period_hours  # 2 chu kỳ

    newest_event = ctx.manifest.get("source_max_event_ts")  # bước transform đã ghi vào manifest
    if not newest_event:
        return [
            new_metric(
                ctx,
                "freshness",
                "freshness_lag",
                None,
                FAIL,
                warn=warn_hours,
                fail=fail_hours,
                detail="nguồn không có bản ghi nào trước snapshot_ts",
            )
        ]

    lag_hours = (ctx.snapshot_ts - datetime.fromisoformat(newest_event)).total_seconds() / 3600
    status = grade(lag_hours, warn_hours, fail_hours)
    return [
        new_metric(
            ctx,
            "freshness",
            "freshness_lag",
            lag_hours,
            status,
            warn=warn_hours,
            fail=fail_hours,
            detail=f"source_max_event_ts={newest_event}; đơn vị giờ",
        )
    ]
