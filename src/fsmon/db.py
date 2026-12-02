"""
Mở kết nối DuckDB.

DuckDB là một cơ sở dữ liệu chạy ngay trong tiến trình Python (không cần server).
Dự án dùng DuckDB để chạy SQL trực tiếp trên file Parquet.
"""

from pathlib import Path

import duckdb


def connect(settings) -> duckdb.DuckDBPyConnection:
    """Mở một kết nối DuckDB mới, có giới hạn RAM và số luồng theo cấu hình."""
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{settings.duckdb_memory_limit}'")  # ví dụ '6GB'
    con.execute(f"SET threads = {settings.duckdb_threads}")
    con.execute("SET preserve_insertion_order = false")  # cho phép DuckDB xử lý song song nhanh hơn
    con.execute("SET TimeZone = 'UTC'")  # mọi thời gian đều tính theo UTC
    con.execute("SET enable_progress_bar = false")  # tắt thanh tiến trình in ra màn hình
    return con


def sql_path(path: Path) -> str:
    """
    Đổi đường dẫn file thành chuỗi để đặt vào câu SQL, ví dụ:
        C:\\data\\x.parquet  ->  'C:/data/x.parquet'
    Dùng dấu / để DuckDB đọc được cả trên Windows.
    """
    text = path.as_posix().replace("'", "''")  # nếu tên file có dấu ' thì nhân đôi lên
    return "'" + text + "'"
