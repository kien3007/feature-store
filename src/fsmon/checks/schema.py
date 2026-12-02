"""
Check về cấu trúc dữ liệu:
  - schema_match       : các cột có đúng tên, đúng kiểu như hợp đồng trong checks.yaml không
  - key_duplicate_rate : có khách hàng nào bị lặp dòng không
"""

import pyarrow as pa
import pyarrow.parquet as pq

from fsmon.checks import FAIL, PASS, WARN, grade, new_metric


def arrow_type_name(arrow_type) -> str:
    """Đổi kiểu dữ liệu của file Parquet sang tên kiểu dùng trong checks.yaml."""
    if pa.types.is_int64(arrow_type):
        return "int64"
    if pa.types.is_integer(arrow_type):
        return f"int{arrow_type.bit_width}"  # ví dụ int32: sai kiểu so với int64
    if pa.types.is_floating(arrow_type):
        if arrow_type.bit_width == 64:
            return "double"
        return f"float{arrow_type.bit_width}"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "string"
    if pa.types.is_timestamp(arrow_type):
        return "timestamp"
    if pa.types.is_boolean(arrow_type):
        return "bool"
    return str(arrow_type)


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

    # Đọc schema của file Parquet: {tên cột: kiểu}
    actual = {}
    for field in pq.read_schema(ctx.staging_path):
        actual[field.name] = arrow_type_name(field.type)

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

    row_count, distinct_keys = ctx.con.execute(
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
