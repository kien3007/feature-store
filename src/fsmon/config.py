"""
Đọc cấu hình của dự án.

Dự án có 2 file cấu hình (định dạng YAML):
  - config/pipeline.yaml : địa chỉ PostgreSQL, tên schema, chu kỳ chạy, thư mục báo cáo...
  - config/checks.yaml   : danh sách feature của từng view (kiểu, null, miền giá trị)
                           và ngưỡng warn/fail của từng check

Hàm load_settings() đọc 2 file này rồi trả về một đối tượng Settings.
Hầu hết các hàm khác trong dự án nhận `settings` làm tham số đầu tiên,
để biết dữ liệu nằm ở bảng nào và ngưỡng của từng check là bao nhiêu.
"""

import os
from datetime import date, datetime, timedelta
from pathlib import Path

import yaml

# Thư mục gốc của repo: file này nằm ở <repo>/src/fsmon/config.py nên đi lên 2 cấp.
PROJECT_ROOT = Path(__file__).resolve().parents[2]


class Settings:
    """Toàn bộ cấu hình của dự án, đã đọc từ 2 file YAML."""

    def __init__(self, root: Path, pipeline: dict, checks: dict):
        self.root = root  # thư mục gốc của repo
        self.pipeline = pipeline  # nội dung file pipeline.yaml (dạng dict)
        self.checks = checks  # nội dung file checks.yaml (dạng dict)

        # ---- Các thư mục trên đĩa ----
        paths = pipeline["paths"]
        self.source_dir = self.full_path(paths["source_dir"])  # dataset/ : file CSV gốc
        self.reports_dir = self.full_path(paths["reports"])  # data/reports/ : báo cáo Evidently
        self.alerts_log = self.full_path(paths["alerts_log"])  # data/alerts.log
        self.feature_repo = self.full_path(paths["feature_repo"])  # feature_repo/ : định nghĩa Feast
        self.data_dir = self.root / "data"  # online store (SQLite) và registry của Feast

        # ---- Cơ sở dữ liệu chứa dữ liệu gốc và feature (PostgreSQL) ----
        # Biến môi trường FSMON_DATA_DSN được ưu tiên hơn file YAML
        self.data_dsn = os.environ.get("FSMON_DATA_DSN") or pipeline["data_db"]["dsn"]
        # Tiền tố tên schema: để trống khi chạy thật; test đặt tiền tố riêng, ví dụ "t1a2b_"
        prefix = os.environ.get("FSMON_SCHEMA_PREFIX", pipeline["data_db"].get("schema_prefix", ""))
        self.raw_schema = prefix + "raw"
        self.staging_schema = prefix + "staging"
        self.published_schema = prefix + "published"
        self.quarantine_schema = prefix + "quarantine"

        # ---- Kho metrics (PostgreSQL hoặc SQLite khi test). FSMON_DB_DSN được ưu tiên ----
        self.dsn = os.environ.get("FSMON_DB_DSN") or pipeline["metrics_db"]["dsn"]

        # ---- Chu kỳ chạy: hằng ngày = 24 giờ ----
        self.period = timedelta(hours=float(pipeline["schedule"]["period_hours"]))

        # ---- Quần thể khách hàng: khách có giao dịch trong N ngày trước snapshot ----
        self.active_window_days = int(pipeline["population"]["active_window_days"])

        # ---- Hợp đồng các feature view: {tên view: {features: {...}, freshness: ..., ...}} ----
        self.views = checks["views"]

        # ---- Baseline: so snapshot mới với tối đa 7 snapshot đã publish gần nhất ----
        self.baseline_window = int(checks["baseline"]["window"])
        self.baseline_min = int(checks["baseline"]["min_snapshots"])

    def full_path(self, path_text: str) -> Path:
        """Đường dẫn trong YAML là tương đối so với thư mục gốc repo; đổi sang đường dẫn đầy đủ."""
        path = Path(path_text)
        if path.is_absolute():
            return path
        return self.root / path

    def check_cfg(self, check_name: str) -> dict:
        """Cấu hình của một check trong checks.yaml, ví dụ check_cfg("psi") -> {severity, warn, fail, bins}."""
        return self.checks["checks"][check_name]

    # ---- Tên bảng trong PostgreSQL ----

    def raw_table(self, name: str) -> str:
        """Bảng dữ liệu gốc, ví dụ raw_table("transactions") -> raw.transactions."""
        return f"{self.raw_schema}.{name}"

    def snapshot_table_name(self, view: str, snapshot_ts: datetime) -> str:
        """Tên bảng (không kèm schema) của một view trong một snapshot, ví dụ s20191001_customer_activity_7d."""
        return f"s{snapshot_ts:%Y%m%d}_{view}"

    def staging_table(self, view: str, snapshot_ts: datetime) -> str:
        """Bảng staging của một view trong một snapshot, ví dụ staging.s20191001_customer_activity_7d."""
        return f"{self.staging_schema}.{self.snapshot_table_name(view, snapshot_ts)}"

    def quarantine_table(self, view: str, snapshot_ts: datetime) -> str:
        """Bảng của snapshot bị chặn, ví dụ quarantine.s20191003_customer_activity_7d."""
        return f"{self.quarantine_schema}.{self.snapshot_table_name(view, snapshot_ts)}"

    def published_table(self, view: str) -> str:
        """Bảng published của một view (nguồn dữ liệu của Feast), ví dụ published.customer_activity_7d."""
        return f"{self.published_schema}.{view}"

    def manifest_table(self) -> str:
        """Bảng lưu manifest (ghi chú) của từng snapshot."""
        return f"{self.staging_schema}.snapshot_manifests"

    def snapshot_from_logical(self, logical_date) -> datetime:
        """
        Đồng hồ phát lại: đổi ngày chạy của Airflow (năm 2026) sang ngày dữ liệu (năm 2019).

            snapshot_ts = data_anchor + (logical_date - wall_anchor)

        Ví dụ với data_anchor = 2019-10-01 và wall_anchor = 2026-11-27:
            logical_date 2026-11-27 -> snapshot 2019-10-01
            logical_date 2026-11-28 -> snapshot 2019-10-02
        """
        day = parse_snapshot_ts(logical_date)
        replay = self.pipeline.get("replay", {})
        if not replay.get("enabled"):
            return day
        data_anchor = parse_snapshot_ts(replay["data_anchor"])
        wall_anchor = parse_snapshot_ts(replay["wall_anchor"])
        days_passed = day - wall_anchor
        return data_anchor + days_passed


def load_settings(root=None) -> Settings:
    """
    Đọc 2 file cấu hình và trả về Settings.

    Thư mục gốc lấy theo thứ tự ưu tiên:
      1. tham số `root` (test dùng để trỏ vào thư mục tạm)
      2. biến môi trường FSMON_ROOT (container Airflow dùng /opt/project)
      3. thư mục repo chứa file này
    """
    if root is None:
        root = os.environ.get("FSMON_ROOT") or PROJECT_ROOT
    root = Path(root).resolve()

    with open(root / "config" / "pipeline.yaml", encoding="utf-8") as f:
        pipeline = yaml.safe_load(f)
    with open(root / "config" / "checks.yaml", encoding="utf-8") as f:
        checks = yaml.safe_load(f)

    return Settings(root, pipeline, checks)


def parse_snapshot_ts(value) -> datetime:
    """
    Đổi một ngày (chuỗi "2019-10-01", date hoặc datetime) thành datetime lúc 00:00:00,
    không kèm múi giờ. Mọi snapshot_ts trong dự án đều ở dạng này.
    """
    if isinstance(value, datetime):
        day = value
    elif isinstance(value, date):
        day = datetime(value.year, value.month, value.day)
    else:
        day = datetime.fromisoformat(str(value))
    return datetime(day.year, day.month, day.day)
