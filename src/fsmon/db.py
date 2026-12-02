"""
Kết nối PostgreSQL, nơi chứa dữ liệu gốc và feature.

Dữ liệu chia thành 4 schema (tên lấy từ settings):
  raw        : transactions, users, cards, mcc_codes
  staging    : snapshot chờ kiểm tra (mỗi snapshot của mỗi view là một bảng) + snapshot_manifests
  published  : snapshot đã qua cổng, mỗi view một bảng (Feast đọc từ đây)
  quarantine : snapshot bị chặn

File này chỉ có các hàm nhỏ dùng chung: mở kết nối, chạy SQL, kiểm tra bảng.
"""

from datetime import datetime

import psycopg


def connect(settings) -> psycopg.Connection:
    """
    Mở một kết nối mới tới PostgreSQL.
    autocommit=True: mỗi câu SQL có hiệu lực ngay; khi cần nhiều câu cùng thành công
    hoặc cùng thất bại thì bọc trong `with conn.transaction():`.
    """
    return psycopg.connect(settings.data_dsn, autocommit=True, options="-c timezone=UTC")


def execute(conn, sql: str, params=None) -> None:
    """Chạy một câu SQL không cần lấy kết quả (CREATE, INSERT, UPDATE, DELETE...)."""
    conn.execute(sql, params)


def query_value(conn, sql: str, params=None):
    """Chạy câu SELECT và lấy đúng một giá trị (cột đầu của dòng đầu)."""
    row = conn.execute(sql, params).fetchone()
    if row is None:
        return None
    return row[0]


def query_rows(conn, sql: str, params=None) -> list:
    """Chạy câu SELECT và lấy mọi dòng (mỗi dòng là một tuple)."""
    return conn.execute(sql, params).fetchall()


def timestamp_sql(ts: datetime) -> str:
    """
    Mốc thời gian KHÔNG múi giờ trong SQL, ví dụ TIMESTAMP '2019-10-01 00:00:00'.
    Dùng để so với cột event_ts của dữ liệu gốc (kiểu timestamp).
    """
    return f"TIMESTAMP '{ts:%Y-%m-%d %H:%M:%S}'"


def timestamptz_sql(ts: datetime) -> str:
    """
    Mốc thời gian CÓ múi giờ (UTC) trong SQL, ví dụ TIMESTAMPTZ '2019-10-01 00:00:00+00'.
    Dùng để so với cột event_timestamp của bảng feature (kiểu timestamptz).
    """
    return f"TIMESTAMPTZ '{ts:%Y-%m-%d %H:%M:%S}+00'"


def table_exists(conn, table: str) -> bool:
    """Bảng có tồn tại không. `table` dạng schema.tên, ví dụ published.customer_profile."""
    return query_value(conn, "SELECT to_regclass(%s) IS NOT NULL", (table,))


def table_columns(conn, table: str) -> dict:
    """Danh sách cột của một bảng theo đúng thứ tự: {tên cột: kiểu PostgreSQL}."""
    schema, name = table.split(".", 1)
    rows = query_rows(
        conn,
        """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
        """,
        (schema, name),
    )
    columns = {}
    for column_name, data_type in rows:
        columns[column_name] = data_type
    return columns


def create_schemas(settings, conn) -> None:
    """Tạo 4 schema và bảng manifest nếu chưa có."""
    for schema in (settings.raw_schema, settings.staging_schema, settings.published_schema, settings.quarantine_schema):
        execute(conn, f"CREATE SCHEMA IF NOT EXISTS {schema}")
    execute(
        conn,
        f"""
        CREATE TABLE IF NOT EXISTS {settings.manifest_table()} (
            snapshot_ts  timestamptz PRIMARY KEY,
            area         text NOT NULL,   -- 'staging' hoặc 'quarantine': snapshot đang nằm ở đâu
            manifest     jsonb NOT NULL,  -- ghi chú của lần chạy: run_id, thời gian từng bước, quyết định cổng...
            updated_at   timestamptz NOT NULL DEFAULT now()
        )
        """,
    )
