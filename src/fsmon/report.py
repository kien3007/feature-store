"""
Sinh báo cáo HTML cho snapshot bị warn hoặc fail.

Mỗi snapshot có vấn đề được tạo một thư mục data/reports/<ngày>/<run_id>/ gồm:
  - <view>.html : báo cáo Evidently so dữ liệu snapshot với baseline (histogram, drift...)
  - index.html  : trang tóm tắt các metric warn/fail và link tới từng báo cáo
Grafana hiển thị link tới index.html trong cột "report".
"""

import html
import logging
from pathlib import Path

from fsmon.db import connect, sql_path

log = logging.getLogger(__name__)


def read_baseline(settings, con, view: str, baseline_runs: list):
    """Đọc dữ liệu baseline của một view (các snapshot đã publish trước đó) thành DataFrame."""
    published_file = settings.published_dir / f"{view}.parquet"
    if not baseline_runs or not published_file.exists():
        return None
    timestamps = []
    for run in baseline_runs:
        timestamps.append(f"TIMESTAMPTZ '{run['snapshot_ts']:%Y-%m-%d %H:%M:%S}+00'")
    return con.execute(
        f"SELECT * FROM read_parquet({sql_path(published_file)}, hive_partitioning=false) "
        f"WHERE event_timestamp IN ({', '.join(timestamps)})"
    ).df()


def format_number(value) -> str:
    if value is None:
        return ""
    return f"{value:.6g}"


def build_evidently_report(settings, con, view: str, spec: dict, snapshot_folder: Path, baseline_runs, output_dir):
    """Sinh báo cáo Evidently cho một view. Trả về tên file HTML, hoặc None nếu không sinh được."""
    from evidently import DataDefinition, Dataset, Report
    from evidently.presets import DataDriftPreset, DataSummaryPreset

    current_file = snapshot_folder / f"{view}.parquet"
    if not current_file.exists():
        return None

    current = con.execute(f"SELECT * FROM read_parquet({sql_path(current_file)}, hive_partitioning=false)").df()
    baseline = read_baseline(settings, con, view, baseline_runs)

    # Chọn feature có mặt ở cả 2 bảng, rồi chia thành cột số và cột phân loại
    numeric_columns = []
    category_columns = []
    for feature, feature_spec in spec["features"].items():
        if feature not in current.columns:
            continue
        if baseline is not None and feature not in baseline.columns:
            continue
        if feature_spec["type"] == "string" or feature_spec.get("categorical"):
            category_columns.append(feature)
        else:
            numeric_columns.append(feature)
    columns = numeric_columns + category_columns
    definition = DataDefinition(numerical_columns=numeric_columns, categorical_columns=category_columns)

    try:
        presets = [DataSummaryPreset()]
        if baseline is not None:
            presets.append(DataDriftPreset())  # có baseline thì so sánh drift
        current_data = Dataset.from_pandas(current[columns], data_definition=definition)
        baseline_data = None
        if baseline is not None:
            baseline_data = Dataset.from_pandas(baseline[columns], data_definition=definition)

        result = Report(presets).run(current_data=current_data, reference_data=baseline_data)
        file_name = f"{view}.html"
        result.save_html(str(output_dir / file_name))
        return file_name
    except Exception as error:
        # Báo cáo chỉ là phần phụ, lỗi ở đây không được làm hỏng pipeline
        log.warning("không sinh được báo cáo Evidently cho %s: %s", view, error)
        return None


def build_reports(settings, store, run: dict, snapshot_folder: Path) -> str:
    """Sinh báo cáo cho mọi view và trang index.html. Trả về URL của index.html."""
    snapshot_ts = run["snapshot_ts"]
    relative_dir = Path(f"{snapshot_ts:%Y-%m-%d}") / run["run_id"][:8]
    output_dir = settings.reports_dir / relative_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    con = connect(settings)
    baseline_runs = store.published_runs(before=snapshot_ts, limit=settings.baseline_window)

    # 1. Một báo cáo Evidently cho mỗi view
    links = []
    for view, spec in settings.views.items():
        file_name = build_evidently_report(settings, con, view, spec, snapshot_folder, baseline_runs, output_dir)
        if file_name:
            links.append((view, file_name))
    con.close()

    # 2. Bảng các metric warn/fail
    table_rows = ""
    for metric in store.metrics_for_run(run["run_id"]):
        if metric["status"] not in ("warn", "fail"):
            continue
        cells = [
            html.escape(metric["feature_view"]),
            html.escape(metric["feature"] or ""),
            html.escape(metric["metric_name"]),
            format_number(metric["value"]),
            format_number(metric["warn_threshold"]),
            format_number(metric["fail_threshold"]),
        ]
        table_rows += "<tr>"
        for cell in cells:
            table_rows += f"<td>{cell}</td>"
        table_rows += f"<td class='{metric['status']}'>{metric['status']}</td>"
        table_rows += f"<td>{html.escape(metric['severity'])}</td>"
        table_rows += f"<td>{html.escape(metric['detail'] or '')}</td>"
        table_rows += "</tr>"

    link_items = ""
    for view, file_name in links:
        link_items += f"<li><a href='{file_name}'>{html.escape(view)}</a></li>"

    fault_text = ""
    if run.get("fault"):
        fault_text = " · fault <code>" + html.escape(run["fault"]) + "</code>"

    # 3. Ghi trang index.html
    page = f"""<!doctype html><html lang="vi"><head><meta charset="utf-8"><title>Snapshot {snapshot_ts:%Y-%m-%d}</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;max-width:1100px}}table{{border-collapse:collapse;width:100%}}
td,th{{border:1px solid #ccc;padding:4px 8px;font-size:13px;text-align:left}}.fail{{color:#b00020;font-weight:600}}
.warn{{color:#b26a00;font-weight:600}}</style></head><body>
<h1>Snapshot {snapshot_ts:%Y-%m-%d}</h1>
<p>run_id <code>{run["run_id"]}</code> · status <b>{html.escape(str(run["status"]))}</b> · health <b>{html.escape(str(run["health"]))}</b>{fault_text}</p>
<p>{html.escape(run.get("reason") or "")}</p>
<h2>Metric warn/fail</h2><table><tr><th>view</th><th>feature</th><th>metric</th><th>value</th><th>warn</th><th>fail</th>
<th>status</th><th>severity</th><th>detail</th></tr>{table_rows}</table>
<h2>Báo cáo Evidently theo view</h2><ul>{link_items}</ul></body></html>"""
    (output_dir / "index.html").write_text(page, encoding="utf-8")

    base_url = settings.pipeline["reports"]["base_url"].rstrip("/")
    return f"{base_url}/{relative_dir.as_posix()}/index.html"
