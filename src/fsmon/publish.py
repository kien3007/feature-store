"""
Bước PUBLISH: đưa snapshot đã qua cổng vào Feast.

Các việc trong file này:
  1. merge_into_published() : chép snapshot từ staging/ sang published/<view>.parquet
  2. ensure_applied()       : chạy `feast apply` nếu định nghĩa feature thay đổi
  3. materialize()          : đẩy snapshot vào online store (SQLite) của Feast
  4. restore_online()       : khi có sự cố, dựng lại online store từ snapshot tốt gần nhất

Feast chỉ đọc dữ liệu trong published/, nên snapshot chưa qua cổng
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

from fsmon.db import connect, sql_path
from fsmon.store import as_utc, utcnow

log = logging.getLogger(__name__)

# File ghi "dấu vân tay" của feature_repo/ ở lần feast apply gần nhất
APPLY_STAMP_FILE = ".feast_applied.sha256"


def timestamptz_sql(ts: datetime) -> str:
    """Viết snapshot_ts thành hằng số thời gian có múi giờ trong SQL."""
    return f"TIMESTAMPTZ '{ts:%Y-%m-%d %H:%M:%S}+00'"


# ============================================================================
# 1. Ghi vào published/
# ============================================================================


def merge_into_published(settings, snapshot_ts: datetime, source_dir: Path) -> dict:
    """
    Ghép snapshot mới vào published/<view>.parquet, cho từng view.

    Cách làm để chạy lại nhiều lần vẫn không sinh dòng trùng (idempotent):
      - lấy dữ liệu cũ, BỎ các dòng có cùng snapshot_ts (nếu trước đó đã publish mốc này)
      - nối thêm dữ liệu mới
      - ghi ra file tạm rồi mới thay file thật (không bao giờ để lộ file ghi dở)

    Trả về {tên view: số dòng của snapshot này trong published/}.
    """
    settings.published_dir.mkdir(parents=True, exist_ok=True)
    con = connect(settings)
    ts = timestamptz_sql(snapshot_ts)
    rows_per_view = {}

    for view in settings.views:
        new_file = source_dir / f"{view}.parquet"
        published_file = settings.published_dir / f"{view}.parquet"
        temp_file = published_file.with_suffix(".parquet.tmp")

        new_data = f"SELECT * FROM read_parquet({sql_path(new_file)}, hive_partitioning=false)"
        if published_file.exists():
            old_data = (
                f"SELECT * FROM read_parquet({sql_path(published_file)}, hive_partitioning=false) "
                f"WHERE event_timestamp <> {ts}"
            )
            # UNION ALL BY NAME: nối 2 bảng theo tên cột (không phụ thuộc thứ tự cột)
            all_data = f"{old_data} UNION ALL BY NAME {new_data}"
        else:
            all_data = new_data

        con.execute(
            f"COPY ({all_data} ORDER BY event_timestamp, client_id) "
            f"TO {sql_path(temp_file)} (FORMAT parquet, COMPRESSION zstd)"
        )
        os.replace(temp_file, published_file)  # thay file: thao tác nguyên tử của hệ điều hành

        rows_per_view[view] = con.execute(
            f"SELECT count(*) FROM read_parquet({sql_path(published_file)}, hive_partitioning=false) "
            f"WHERE event_timestamp = {ts}"
        ).fetchone()[0]

    con.close()
    return rows_per_view


def remove_from_published(settings, snapshot_ts: datetime) -> None:
    """Gỡ mọi dòng của một snapshot khỏi published/ (dùng khi snapshot lỗi sau khi đã publish)."""
    con = connect(settings)
    ts = timestamptz_sql(snapshot_ts)
    for view in settings.views:
        published_file = settings.published_dir / f"{view}.parquet"
        if not published_file.exists():
            continue
        temp_file = published_file.with_suffix(".parquet.tmp")
        con.execute(
            f"COPY (SELECT * FROM read_parquet({sql_path(published_file)}, hive_partitioning=false) "
            f"WHERE event_timestamp <> {ts} ORDER BY event_timestamp, client_id) "
            f"TO {sql_path(temp_file)} (FORMAT parquet, COMPRESSION zstd)"
        )
        os.replace(temp_file, published_file)
    con.close()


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


def feast(settings, *args) -> str:
    """Chạy một lệnh feast, ví dụ feast(settings, "apply"). Lỗi thì ném RuntimeError."""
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
    stamp_file = settings.root / "data" / APPLY_STAMP_FILE
    registry_file = settings.root / "data" / "registry.db"
    fingerprint = feature_repo_fingerprint(settings)

    already_applied = registry_file.exists() and stamp_file.exists() and stamp_file.read_text().strip() == fingerprint
    if already_applied and not force:
        return False

    # Feast cần file batch source đã tồn tại để đọc schema khi apply
    missing_views = []
    for view in settings.views:
        if not (settings.published_dir / f"{view}.parquet").exists():
            missing_views.append(view)
    if missing_views:
        raise RuntimeError(f"chưa có published/ cho {missing_views}; publish ít nhất một snapshot trước khi apply")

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
    return settings.root / "data" / "online_store.db"


def publish(settings, store, snapshot_ts: datetime, run_id: str, source_dir: Path | None = None) -> dict:
    """
    Publish một snapshot: ghi vào published/, apply nếu cần, materialize nếu nên.

    Không materialize nếu snapshot này CŨ HƠN snapshot đang phục vụ online
    (ví dụ duyệt tay một snapshot cũ): nếu không, online store sẽ bị lùi về dữ liệu cũ.
    """
    if source_dir is None:
        source_dir = settings.staging_snapshot_dir(snapshot_ts)

    rows_per_view = merge_into_published(settings, snapshot_ts, source_dir)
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
    Dựng lại online store từ snapshot đã publish gần nhất.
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
