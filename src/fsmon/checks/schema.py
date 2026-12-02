"""
Check về cấu trúc dữ liệu:
  - schema_match       : các cột có đúng tên, đúng kiểu như hợp đồng trong checks.yaml không
  - key_duplicate_rate : có khách hàng nào bị lặp dòng không
"""

from fsmon.checks import FAIL, PASS, WARN, grade, new_metric
from fsmon.db import table_columns

# Tên kiểu của PostgreSQL -> tên kiểu dùng trong checks.yaml
POSTGRES_TYPE_NAMES = {
    "bigint": "int64",
    "integer": "int32",
    "smallint": "int16",
    "double precision": "double",
    "real": "float32",
    "numeric": "numeric",
    "text": "string",
    "character varying": "string",
    "timestamp with time zone": "timestamp",
    "timestamp without time zone": "timestamp",
    "boolean": "bool",
}


def postgres_type_name(data_type: str) -> str:
    """Đổi kiểu dữ liệu của PostgreSQL sang tên kiểu dùng trong checks.yaml (kiểu lạ thì giữ nguyên)."""
    return POSTGRES_TYPE_NAMES.get(data_type, data_type)


def expected_columns(ctx) -> dict:
    """Các cột phải có theo hợp đồng: cột hệ thống (client_id, timestamp) + các feature."""
    columns = dict(ctx.settings.checks["system_columns"])
    for feature_name, spec in ctx.features.items():
        columns[feature_name] = spec["type"]
    return columns


def schema_match(ctx) -> list:
    """
    So cột thực tế trong file staging với hợp đồng.
      - thiếu cột hoặc sai kiểu -> fail
      - chỉ thừa cột lạ          -> warn
    Giá trị metric = số vấn đề tìm thấy (0 là khớp hoàn toàn).
    """
    expected = expected_columns(ctx)

    # Đọc danh sách cột của bảng staging: {tên cột: kiểu}
    actual = {}
    for column, data_type in table_columns(ctx.conn, ctx.table).items():
        actual[column] = postgres_type_name(data_type)

    missing = []  # cột thiếu
    changed = []  # cột sai kiểu
    extra = []  # cột lạ
    for column, expected_type in expected.items():
        if column not in actual:
            missing.append(column)
        elif actual[column] != expected_type:
            changed.append(f"{column}:{expected_type}->{actual[column]}")
    for column in actual:
        if column not in expected:
            extra.append(column)

    # Ghi lại các cột dùng được (đúng tên, đúng kiểu) cho các check sau
    ctx.usable = {}
    for column, expected_type in expected.items():
        if column in actual and actual[column] == expected_type:
            ctx.usable[column] = expected_type

    if missing or changed:
        status = FAIL
    elif extra:
        status = WARN
    else:
        status = PASS

    detail_parts = []
    if missing:
        detail_parts.append("missing=" + ",".join(missing))
    if changed:
        detail_parts.append("type_changed=" + ",".join(changed))
    if extra:
        detail_parts.append("extra=" + ",".join(extra))
    detail = "; ".join(detail_parts) or None

    problem_count = len(missing) + len(changed) + len(extra)
    return [new_metric(ctx, "schema", "schema_match", problem_count, status, warn=0, fail=0, detail=detail)]


def key_duplicate_rate(ctx) -> list:
    """
    Tỷ lệ dòng bị trùng khóa (client_id, event_timestamp).
    Mỗi khách chỉ được có đúng 1 dòng trong một snapshot; có trùng là fail.
    """
    if "client_id" not in ctx.usable:
        return []

    row_count, distinct_keys = ctx.conn.execute(
        f"SELECT count(*), count(DISTINCT (client_id, event_timestamp)) FROM {ctx.staging_table()}"
    ).fetchone()

    if row_count == 0:
        duplicate_rate = 0.0
    else:
        duplicate_rate = (row_count - distinct_keys) / row_count

    fail_threshold = ctx.cfg("key_duplicate_rate")["fail"]
    status = grade(duplicate_rate, fail=fail_threshold)
    detail = f"rows={row_count}; distinct_keys={distinct_keys}"
    return [new_metric(ctx, "schema", "key_duplicate_rate", duplicate_rate, status, fail=fail_threshold, detail=detail)]
