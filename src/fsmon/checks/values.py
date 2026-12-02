"""
Check giá trị của từng feature:
  - null_rate         : tỷ lệ ô trống
  - inf_nan_count     : số giá trị vô cực hoặc NaN (chỉ với cột số thực)
  - out_of_range_rate : tỷ lệ giá trị nằm ngoài miền cho phép (ví dụ tỷ lệ phải trong [0, 1])
  - distinct_count    : số giá trị khác nhau; chỉ còn 1 nghĩa là feature thành hằng số

Mỗi feature được kiểm tra bằng vài câu SQL nhỏ, dễ đọc.
"""

from fsmon.checks import INFO, PASS, WARN, grade, new_metric


def quote(column: str) -> str:
    """Đặt tên cột trong dấu ngoặc kép cho SQL, ví dụ amount -> "amount"."""
    return '"' + column.replace('"', '""') + '"'


def count_rows(ctx, condition: str) -> int:
    """Đếm số dòng trong file staging thỏa một điều kiện SQL."""
    return ctx.conn.execute(f"SELECT count(*) FROM {ctx.staging_table()} WHERE {condition}").fetchone()[0]


def value_checks(ctx) -> list:
    """Chạy 4 loại check giá trị cho mọi feature có cột hợp lệ."""
    total_rows = ctx.conn.execute(f"SELECT count(*) FROM {ctx.staging_table()}").fetchone()[0]

    metrics = []
    for feature, spec in ctx.features.items():
        if feature not in ctx.usable:
            continue  # cột bị thiếu hoặc sai kiểu: check schema đã báo, ở đây bỏ qua
        column = quote(feature)

        metrics.append(check_null_rate(ctx, feature, spec, column, total_rows))

        if spec["type"] == "double":
            metrics.append(check_inf_nan(ctx, feature, column))

        range_metric = check_out_of_range(ctx, feature, spec, column, total_rows)
        if range_metric is not None:
            metrics.append(range_metric)

        if spec.get("categorical") or spec["type"] in ("int64", "string"):
            metrics.append(check_distinct_count(ctx, feature, column, total_rows))

    return metrics


def check_null_rate(ctx, feature, spec, column, total_rows):
    """
    Tỷ lệ null.
      - Cột không được phép null (nullable: false): có null là fail ngay.
      - Cột được phép null: so với tỷ lệ null của baseline;
        tăng hơn 5 điểm % là warn, hơn 20 điểm % là fail.
    """
    null_count = count_rows(ctx, f"{column} IS NULL")
    null_rate = null_count / total_rows if total_rows else 0.0
    cfg = ctx.cfg("null_rate")

    if not spec.get("nullable", True):
        status = grade(null_rate, fail=0.0)
        return new_metric(
            ctx, "value", "null_rate", null_rate, status, feature=feature, fail=0.0, detail="nullable=false"
        )

    baseline_null_rate = ctx.store.baseline_median(ctx.baseline_run_ids, ctx.view, "null_rate", feature)
    if baseline_null_rate is None:
        return new_metric(
            ctx, "value", "null_rate", null_rate, INFO, feature=feature, relative=True, detail="no baseline"
        )

    # Ngưỡng = null của baseline + độ tăng cho phép (lưu cùng thang đo để Grafana vẽ đường ngưỡng)
    warn = baseline_null_rate + cfg["warn_delta"]
    fail = baseline_null_rate + cfg["fail_delta"]
    status = grade(null_rate, warn, fail)
    change_in_points = (null_rate - baseline_null_rate) * 100
    detail = f"baseline_null_rate={baseline_null_rate:.4f}; delta_pp={change_in_points:+.2f}"
    return new_metric(
        ctx,
        "value",
        "null_rate",
        null_rate,
        status,
        feature=feature,
        warn=warn,
        fail=fail,
        relative=True,
        detail=detail,
    )


def check_inf_nan(ctx, feature, column):
    """Số giá trị vô cực hoặc NaN; có là fail."""
    # Trong PostgreSQL, NaN và vô cực là các giá trị đặc biệt của kiểu double precision
    bad_count = count_rows(
        ctx,
        f"{column} = 'NaN'::double precision OR {column} IN ('Infinity'::double precision, '-Infinity'::double precision)",
    )
    fail = ctx.cfg("inf_nan_count")["fail"]
    status = grade(bad_count, fail=fail)
    return new_metric(ctx, "value", "inf_nan_count", bad_count, status, feature=feature, fail=fail)


def check_out_of_range(ctx, feature, spec, column, total_rows):
    """Tỷ lệ giá trị nằm ngoài [min, max] khai báo trong checks.yaml. Không khai báo range thì bỏ qua."""
    value_range = spec.get("range")
    if not value_range:
        return None

    minimum, maximum = value_range[0], value_range[1]
    conditions = []
    if minimum is not None:
        conditions.append(f"{column} < {minimum}")
    if maximum is not None:
        conditions.append(f"{column} > {maximum}")
    if not conditions:
        return None

    outside_count = count_rows(ctx, " OR ".join(conditions))
    outside_rate = outside_count / total_rows if total_rows else 0.0
    cfg = ctx.cfg("out_of_range_rate")
    status = grade(outside_rate, cfg["warn"], cfg["fail"])
    return new_metric(
        ctx,
        "value",
        "out_of_range_rate",
        outside_rate,
        status,
        feature=feature,
        warn=cfg["warn"],
        fail=cfg["fail"],
        detail=f"range={value_range}",
    )


def check_distinct_count(ctx, feature, column, total_rows):
    """Số giá trị khác nhau. Chỉ còn 1 giá trị (feature thành hằng số) thì cảnh báo."""
    distinct = ctx.conn.execute(f"SELECT count(DISTINCT {column}) FROM {ctx.staging_table()}").fetchone()[0]
    warn = ctx.cfg("distinct_count")["warn"]
    if total_rows and distinct <= warn:
        status = WARN
    else:
        status = PASS
    return new_metric(ctx, "value", "distinct_count", distinct, status, feature=feature, warn=warn)
