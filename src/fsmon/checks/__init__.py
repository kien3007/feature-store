"""
Các check sức khỏe của một snapshot (bước AUDIT).

Gói này gồm:
  - __init__.py : các thứ dùng chung (trạng thái, hàm so ngưỡng, CheckContext, new_metric)
  - schema.py   : schema_match, key_duplicate_rate
  - volume.py   : row_count, row_count_change, entity_coverage, freshness_lag
  - values.py   : null_rate, inf_nan_count, out_of_range_rate, distinct_count
  - drift.py    : psi, mean_shift_z

Mỗi check là một hàm nhận `ctx` (CheckContext) và trả về một danh sách Metric.

Hai loại check:
  - Check TUYỆT ĐỐI: so với một ngưỡng cố định (ví dụ "không được có null").
    Áp dụng ngay từ snapshot đầu tiên.
  - Check TƯƠNG ĐỐI: so với baseline = các snapshot đã publish trước đó (ví dụ PSI).
    Nếu chưa đủ 7 snapshot baseline, check vẫn ghi số đo nhưng chỉ ở trạng thái "info",
    không được chặn snapshot (vì baseline chưa đáng tin).
"""

from fsmon.db import sql_path
from fsmon.store import Metric

# Các trạng thái của một metric
PASS = "pass"  # đạt
WARN = "warn"  # vượt ngưỡng cảnh báo
FAIL = "fail"  # vượt ngưỡng lỗi
INFO = "info"  # chỉ ghi nhận, không đánh giá


def grade(value, warn=None, fail=None, lower_is_worse=False) -> str:
    """
    So một giá trị với ngưỡng warn và fail, trả về "pass", "warn", "fail" hoặc "info".

    Bình thường giá trị càng LỚN càng xấu (ví dụ null_rate):
        value > fail  -> fail
        value > warn  -> warn
    Nếu lower_is_worse=True thì giá trị càng NHỎ càng xấu (ví dụ entity_coverage):
        value < fail  -> fail
        value < warn  -> warn
    Bằng đúng ngưỡng thì vẫn là pass. Không có giá trị (None) thì là info.
    """
    if value is None:
        return INFO

    if lower_is_worse:
        if fail is not None and value < fail:
            return FAIL
        if warn is not None and value < warn:
            return WARN
        return PASS

    if fail is not None and value > fail:
        return FAIL
    if warn is not None and value > warn:
        return WARN
    return PASS


def is_numeric(feature_type: str) -> bool:
    """Feature có phải kiểu số không (int64 hoặc double)."""
    return feature_type == "int64" or feature_type == "double"


class CheckContext:
    """
    Mọi thứ một check cần biết khi kiểm tra MỘT feature view của MỘT snapshot.
    Bước audit tạo một CheckContext cho mỗi view rồi truyền vào từng check.
    """

    def __init__(self, settings, store, con, view, snapshot_ts, staging_path, manifest, baseline_runs):
        self.settings = settings
        self.store = store  # kho metrics (để lấy giá trị baseline)
        self.con = con  # kết nối DuckDB để chạy SQL
        self.view = view  # tên feature view, ví dụ "customer_activity_7d"
        self.snapshot_ts = snapshot_ts  # mốc snapshot đang kiểm tra
        self.staging_path = staging_path  # file parquet của view này trong staging
        self.manifest = manifest  # nội dung manifest.json của snapshot
        self.baseline_runs = baseline_runs  # các lần chạy đã publish trước đó (tối đa 7), mới nhất trước

        # Hợp đồng của view trong checks.yaml
        self.contract = settings.views[view]
        # {tên feature: {type, nullable, range, ...}}
        self.features = self.contract["features"]
        # File của view trong published/ (nơi chứa các snapshot baseline)
        self.published_path = settings.published_dir / f"{view}.parquet"

        # Check schema sẽ điền vào đây những cột có đúng tên và đúng kiểu.
        # Các check sau chỉ kiểm tra những cột này (cột sai kiểu thì bỏ qua để tránh lỗi SQL).
        self.usable = {}

        # Danh sách run_id của baseline
        self.baseline_run_ids = []
        for run in baseline_runs:
            self.baseline_run_ids.append(run["run_id"])

        # Đã đủ số snapshot baseline để tin được chưa (mặc định cần 7)
        self.baseline_ready = len(baseline_runs) >= settings.baseline_min

        # Chuỗi mô tả baseline, ghi vào cột baseline_ref, ví dụ "median_7:2019-09-01..2019-09-07"
        self.baseline_ref = self._describe_baseline()

    def _describe_baseline(self) -> str:
        count = len(self.baseline_runs)
        if count == 0:
            return "baseline_incomplete(n=0)"
        dates = [run["snapshot_ts"] for run in self.baseline_runs]
        text = f"median_{count}:{min(dates):%Y-%m-%d}..{max(dates):%Y-%m-%d}"
        if self.baseline_ready:
            return text
        return f"baseline_incomplete(n={count});{text}"

    def staging_table(self) -> str:
        """Đoạn SQL để đọc file staging của view, dùng trong câu FROM."""
        return f"read_parquet({sql_path(self.staging_path)}, hive_partitioning=false)"

    def baseline_table(self) -> str | None:
        """
        Đoạn SQL để đọc dữ liệu baseline: các dòng trong published/ thuộc những snapshot baseline.
        Trả về None nếu chưa có baseline.
        """
        if not self.baseline_runs or not self.published_path.exists():
            return None
        timestamps = []
        for run in self.baseline_runs:
            timestamps.append(f"TIMESTAMPTZ '{run['snapshot_ts']:%Y-%m-%d %H:%M:%S}+00'")
        timestamp_list = ", ".join(timestamps)
        return (
            f"(SELECT * FROM read_parquet({sql_path(self.published_path)}, hive_partitioning=false) "
            f"WHERE event_timestamp IN ({timestamp_list}))"
        )

    def cfg(self, check_name: str) -> dict:
        """Cấu hình của một check trong checks.yaml."""
        return self.settings.check_cfg(check_name)


def new_metric(
    ctx: CheckContext,
    group: str,
    name: str,
    value,
    status: str,
    feature=None,
    warn=None,
    fail=None,
    relative=False,
    detail=None,
) -> Metric:
    """
    Tạo một Metric cho view đang kiểm tra.

    group    : nhóm check (schema, volume, freshness, value, drift)
    name     : tên metric, ví dụ "null_rate"
    relative : True nếu là check tương đối (so với baseline)

    Với check tương đối mà baseline chưa đủ: hạ trạng thái xuống "info"
    và ghi trạng thái gốc vào detail, để check này không chặn snapshot.
    """
    baseline_ref = None
    if relative:
        baseline_ref = ctx.baseline_ref
        if not ctx.baseline_ready and status in (PASS, WARN, FAIL):
            note = f"baseline_incomplete; raw_status={status}"
            if detail:
                note = note + "; " + detail
            detail = note
            status = INFO

    # Mức độ (blocker / advisory / ...) lấy từ checks.yaml; metric không có trong đó thì là "info"
    if name in ctx.settings.checks["checks"]:
        severity = ctx.cfg(name)["severity"]
    else:
        severity = "info"

    if value is not None:
        value = float(value)

    return Metric(
        feature_view=ctx.view,
        feature=feature,
        check_name=group,
        metric_name=name,
        value=value,
        status=status,
        severity=severity,
        warn_threshold=warn,
        fail_threshold=fail,
        baseline_ref=baseline_ref,
        detail=detail,
    )
