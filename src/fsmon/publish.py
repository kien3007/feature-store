"""
Bước PUBLISH: đưa snapshot đã qua cổng vào Feast.

Các việc trong file này:
  1. merge_into_published() : chép snapshot từ bảng staging sang bảng published.<view>
  2. ensure_applied()       : chạy `feast apply` nếu định nghĩa feature thay đổi
  3. materialize()          : đẩy snapshot vào online store (SQLite) của Feast
  4. restore_online()       : khi có sự cố, dựng lại online store từ snapshot tốt gần nhất

Feast chỉ đọc dữ liệu trong schema published, nên snapshot chưa qua cổng
không bao giờ lọt được vào training hay serving.
"""

import hashlib
import logging
import os
import shutil
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

from fsmon.db import connect, execute, query_value, table_columns, table_exists, timestamptz_sql
from fsmon.store import as_utc, utcnow

log = logging.getLogger(__name__)

# File ghi "dấu vân tay" của feature_repo/ ở lần feast apply gần nhất
APPLY_STAMP_FILE = ".feast_applied.sha256"


# Kiểu trong checks.yaml -> kiểu cột trong PostgreSQL
POSTGRES_TYPES = {"int64": "bigint", "double": "double precision", "string": "text", "timestamp": "timestamptz"}


# ============================================================================
# 1. Ghi vào published
# ============================================================================


def contract_columns(settings, view: str) -> dict:
    """Các cột của một view theo hợp đồng trong checks.yaml: {tên cột: kiểu PostgreSQL}."""
    columns = {}
    for column, contract_type in settings.checks["system_columns"].items():
        columns[column] = POSTGRES_TYPES[contract_type]
    for feature, spec in settings.views[view]["features"].items():
        columns[feature] = POSTGRES_TYPES[spec["type"]]
    return columns


def create_published_table(settings, conn, view: str) -> None:
    """Tạo bảng published.<view> theo đúng hợp đồng nếu chưa có."""
    table = settings.published_table(view)
    if table_exists(conn, table):
        return
    column_list = ", ".join(f'"{name}" {sql_type}' for name, sql_type in contract_columns(settings, view).items())
    execute(conn, f"CREATE TABLE {table} ({column_list})")
    # Index giúp Feast và các check tìm nhanh theo mốc thời gian và theo khách hàng
    execute(conn, f"CREATE INDEX ON {table} (event_timestamp)")
    execute(conn, f"CREATE INDEX ON {table} (client_id, event_timestamp)")


def merge_into_published(settings, snapshot_ts: datetime, source_area: str = "staging") -> dict:
    """
    Chép snapshot vào bảng published.<view>, cho từng view.

    Cách làm để chạy lại nhiều lần vẫn không sinh dòng trùng (idempotent):
      trong MỘT transaction, xóa các dòng có cùng snapshot_ts rồi chèn dữ liệu mới.
    Transaction đảm bảo hoặc cả hai bước cùng thành công, hoặc không có gì thay đổi,
    nên Feast không bao giờ thấy dữ liệu ghi dở.

    Chỉ chép các cột có trong hợp đồng (cột lạ ở staging, nếu có, không được đưa sang).
    Trả về {tên view: số dòng của snapshot này trong published}.
    """
    conn = connect(settings)
    ts = timestamptz_sql(snapshot_ts)
    rows_per_view = {}

    for view in settings.views:
        create_published_table(settings, conn, view)
        published = settings.published_table(view)
        if source_area == "staging":
            source = settings.staging_table(view, snapshot_ts)
        else:
            source = settings.quarantine_table(view, snapshot_ts)

        source_columns = table_columns(conn, source)
        columns = [column for column in contract_columns(settings, view) if column in source_columns]
        column_list = ", ".join(f'"{column}"' for column in columns)

        with conn.transaction():
            execute(conn, f"DELETE FROM {published} WHERE event_timestamp = {ts}")
            execute(conn, f"INSERT INTO {published} ({column_list}) SELECT {column_list} FROM {source}")

        rows_per_view[view] = query_value(conn, f"SELECT count(*) FROM {published} WHERE event_timestamp = {ts}")

    conn.close()
    return rows_per_view


def remove_from_published(settings, snapshot_ts: datetime) -> None:
    """Gỡ mọi dòng của một snapshot khỏi các bảng published (dùng khi snapshot lỗi sau khi đã publish)."""
    conn = connect(settings)
    ts = timestamptz_sql(snapshot_ts)
    for view in settings.views:
        published = settings.published_table(view)
        if table_exists(conn, published):
            execute(conn, f"DELETE FROM {published} WHERE event_timestamp = {ts}")
    conn.close()


# ============================================================================
# 2. feast apply
# ============================================================================


def feature_repo_fingerprint(settings) -> str:
    """
    "Dấu vân tay" SHA-256 của các file định nghĩa Feast (feature_repo/*.py và feature_store.yaml).
    Chỉ cần một file đổi là dấu vân tay đổi.
    """
    files = sorted(settings.feature_repo.glob("*.py"))
    files.append(settings.feature_repo / "feature_store.yaml")

    hasher = hashlib.sha256()
    for file in files:
        hasher.update(file.name.encode())
        content = file.read_bytes().replace(b"\r\n", b"\n")  # bỏ khác biệt xuống dòng Windows/Linux
        hasher.update(content)
    return hasher.hexdigest()


def find_feast_command() -> list:
    """Tìm lệnh `feast` nằm cùng môi trường Python đang chạy."""
    python_dir = Path(sys.executable).parent
    for name in ("feast", "feast.exe"):
        candidate = python_dir / name
        if candidate.exists():
            return [str(candidate)]
    found = shutil.which("feast")
    if found:
        return [found]
    return [sys.executable, "-c", "from feast.cli.cli import cli; cli()"]


def set_feast_environment(settings) -> None:
    """
    feature_store.yaml đọc thông tin kết nối PostgreSQL từ biến môi trường (${FSMON_PG_HOST}, ...).
    Hàm này đặt các biến đó từ settings.data_dsn, để Feast trỏ đúng vào cơ sở dữ liệu
    và đúng schema published (test dùng schema riêng).
    """
    url = urlparse(settings.data_dsn)  # ví dụ postgresql://fsmon:fsmon@localhost:5432/fsmon
    os.environ["FSMON_PG_HOST"] = url.hostname or "localhost"
    os.environ["FSMON_PG_PORT"] = str(url.port or 5432)
    os.environ["FSMON_PG_DB"] = url.path.lstrip("/")
    os.environ["FSMON_PG_USER"] = url.username or ""
    os.environ["FSMON_PG_PASSWORD"] = url.password or ""
    os.environ["FSMON_PUBLISHED_SCHEMA"] = settings.published_schema


def feast(settings, *args) -> str:
    """Chạy một lệnh feast, ví dụ feast(settings, "apply"). Lỗi thì ném RuntimeError."""
    set_feast_environment(settings)
    command = find_feast_command() + ["-c", str(settings.feature_repo)] + list(args)
    env = dict(os.environ)
    env["PYTHONIOENCODING"] = "utf-8"
    env["FEAST_USAGE"] = "False"  # tắt gửi thống kê sử dụng
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace", env=env)
    if result.returncode != 0:
        raise RuntimeError(f"feast {' '.join(args)} lỗi:\n{result.stdout}\n{result.stderr}")
    return result.stdout


def ensure_applied(settings, force: bool = False) -> bool:
    """
    Chạy `feast apply` nếu cần. Trả về True nếu đã chạy.

    Chạy apply mỗi ngày là tốn thời gian, nên chỉ chạy khi:
      - chưa có registry.db (lần đầu), hoặc
      - dấu vân tay của feature_repo/ khác lần apply trước, hoặc
      - force=True
    """
    stamp_file = settings.data_dir / APPLY_STAMP_FILE
    registry_file = settings.data_dir / "registry.db"
    fingerprint = feature_repo_fingerprint(settings)

    already_applied = registry_file.exists() and stamp_file.exists() and stamp_file.read_text().strip() == fingerprint
    if already_applied and not force:
        return False

    # Feast cần bảng nguồn đã tồn tại để đọc schema khi apply
    conn = connect(settings)
    missing_views = []
    for view in settings.views:
        if not table_exists(conn, settings.published_table(view)):
            missing_views.append(view)
    conn.close()
    if missing_views:
        raise RuntimeError(f"chưa có bảng published cho {missing_views}; publish ít nhất một snapshot trước khi apply")

    log.info("feast apply")
    feast(settings, "apply")
    stamp_file.write_text(fingerprint)
    return True


# ============================================================================
# 3. Materialize vào online store
# ============================================================================


def feature_store(settings):
    """Mở đối tượng FeatureStore của Feast trỏ vào feature_repo/."""
    from feast import FeatureStore

    set_feast_environment(settings)
    return FeatureStore(repo_path=str(settings.feature_repo))


def materialize(settings, snapshot_ts: datetime) -> None:
    """
    Đẩy đúng MỘT snapshot vào online store: lấy các dòng có thời gian trong ±1 phút quanh snapshot_ts.

    Vì sao không dùng `feast materialize-incremental`? Lệnh đó bắt đầu từ "bây giờ trừ TTL",
    tức năm 2026, trong khi dữ liệu phát lại nằm ở năm 2019, nên sẽ không lấy được gì.
    """
    ts = as_utc(snapshot_ts)
    store = feature_store(settings)
    store.materialize(
        start_date=ts - timedelta(minutes=1),
        end_date=ts + timedelta(minutes=1),
        feature_views=list(settings.views),
    )


def online_db_path(settings) -> Path:
    """File SQLite của online store."""
    return settings.data_dir / "online_store.db"


def publish(settings, store, snapshot_ts: datetime, run_id: str) -> dict:
    """
    Publish một snapshot: ghi vào bảng published, apply nếu cần, materialize nếu nên.

    Không materialize nếu snapshot này CŨ HƠN snapshot đang phục vụ online
    (ví dụ duyệt tay một snapshot cũ): nếu không, online store sẽ bị lùi về dữ liệu cũ.
    """
    rows_per_view = merge_into_published(settings, snapshot_ts)
    ensure_applied(settings)

    serving = store.serving_snapshot(exclude_run=run_id)  # snapshot đang phục vụ online
    this_snapshot = as_utc(snapshot_ts)
    should_materialize = serving is None or this_snapshot >= serving

    if should_materialize:
        materialize(settings, snapshot_ts)
    else:
        log.info("bỏ qua materialize: %s cũ hơn snapshot đang phục vụ %s", this_snapshot, serving)

    store.update_run(run_id, status="published", published_at=utcnow(), materialized=should_materialize)
    return {"rows": rows_per_view, "materialized": should_materialize}


# ============================================================================
# 4. Khôi phục online store
# ============================================================================


def clear_online(settings) -> None:
    """
    Xóa mọi dòng trong các bảng của online store.
    Không xóa file .db vì trên Windows file đang mở thì không xóa được.
    """
    db_file = online_db_path(settings)
    if not db_file.exists():
        return

    project = feature_store(settings).project  # Feast đặt tên bảng là <project>_<view>
    conn = sqlite3.connect(db_file, timeout=30)
    try:
        tables = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
        for (table_name,) in tables:
            if table_name.startswith(project + "_"):
                conn.execute(f'DELETE FROM "{table_name}"')
        conn.commit()
    finally:
        conn.close()


def restore_online(settings, store) -> datetime | None:
    """
    Dựng lại online store từ snapshot đã publish gần nhất (dữ liệu lấy từ bảng published).
    Trả về snapshot_ts đã khôi phục, hoặc None nếu không có snapshot nào.
    """
    latest_good = store.published_runs(limit=1)
    clear_online(settings)
    if not latest_good:
        log.warning("không có snapshot đã publish nào để khôi phục")
        return None

    good_run = latest_good[0]
    ensure_applied(settings)
    materialize(settings, good_run["snapshot_ts"])
    store.update_run(good_run["run_id"], materialized=True)
    log.info("đã khôi phục online store về snapshot %s", good_run["snapshot_ts"])
    return good_run["snapshot_ts"]
