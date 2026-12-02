"""Bảng metrics được định nghĩa ở hai nơi: sql/schema.sql (PostgreSQL trong Docker tạo bảng
từ file này) và src/fsmon/store.py (code đọc, ghi). Test này bảo đảm hai nơi luôn khớp nhau."""

import re

from fsmon.store import snapshot_metrics, snapshot_runs
from tests.conftest import REPO


def columns_in_schema_sql(table_name: str) -> list:
    """Danh sách cột (theo thứ tự) của một bảng trong sql/schema.sql."""
    sql = (REPO / "sql" / "schema.sql").read_text(encoding="utf-8")
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {table_name} \((.*?)\n\);", sql, re.S)
    assert match, f"không thấy CREATE TABLE {table_name} trong schema.sql"
    columns = []
    for line in match.group(1).splitlines():
        line = line.split("--")[0].strip()  # bỏ comment
        if line:
            columns.append(line.split()[0])
    return columns


def test_snapshot_runs_matches_schema_sql():
    assert columns_in_schema_sql("snapshot_runs") == [column.name for column in snapshot_runs.columns]


def test_snapshot_metrics_matches_schema_sql():
    assert columns_in_schema_sql("snapshot_metrics") == [column.name for column in snapshot_metrics.columns]
