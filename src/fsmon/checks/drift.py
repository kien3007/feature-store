"""
Check độ lệch phân phối (drift) của các feature số, so với baseline:
  - psi          : Population Stability Index, đo phân phối thay đổi bao nhiêu
  - mean_shift_z : trung bình dịch đi bao nhiêu lần độ lệch chuẩn
  - mean         : giá trị trung bình (chỉ ghi nhận, để vẽ biểu đồ)

Drift chỉ CẢNH BÁO (advisory), không chặn snapshot, vì hành vi khách hàng
có thể thay đổi thật chứ không phải lỗi dữ liệu.
"""

import math

import numpy as np

from fsmon.checks import INFO, grade, is_numeric, new_metric

# Số rất nhỏ thay cho tỷ lệ 0, để không phải chia cho 0 hay tính log(0)
EPS = 1e-4


def psi(expected, actual, bins: int = 10) -> float:
    """
    Tính PSI giữa dữ liệu baseline (expected) và dữ liệu mới (actual).

        PSI = tổng của (a_i - e_i) * ln(a_i / e_i)

    với e_i, a_i là tỷ lệ dòng rơi vào ô thứ i của baseline và của dữ liệu mới.
    Quy ước: PSI < 0.1 là ổn, 0.1 - 0.25 là lệch vừa, > 0.25 là lệch mạnh.
    """
    expected = np.asarray(expected, dtype="float64")
    actual = np.asarray(actual, dtype="float64")
    if len(expected) == 0 or len(actual) == 0:
        return float("nan")

    # Bước 1: tách giá trị hợp lệ; null/NaN sẽ được đếm vào một ô riêng
    expected_values = expected[np.isfinite(expected)]
    actual_values = actual[np.isfinite(actual)]

    # Bước 2: chia ô theo phân vị của baseline (10 ô thì cắt ở 10%, 20%, ..., 90%).
    #         Bỏ các mốc cắt trùng nhau (xảy ra khi nhiều giá trị bằng nhau).
    if len(expected_values) > 0:
        cut_percentiles = np.linspace(0, 1, bins + 1)[1:-1]
        edges = np.unique(np.quantile(expected_values, cut_percentiles))
    else:
        edges = np.array([])
    bin_count = len(edges) + 1

    # Bước 3: đếm số giá trị rơi vào mỗi ô
    expected_counts = np.bincount(np.searchsorted(edges, expected_values, side="right"), minlength=bin_count)
    actual_counts = np.bincount(np.searchsorted(edges, actual_values, side="right"), minlength=bin_count)

    # Bước 4: thêm ô thứ (bin_count + 1) cho null/NaN, rồi đổi số đếm thành tỷ lệ
    expected_null = len(expected) - len(expected_values)
    actual_null = len(actual) - len(actual_values)
    expected_share = np.append(expected_counts, expected_null) / len(expected)
    actual_share = np.append(actual_counts, actual_null) / len(actual)

    # Bước 5: ô có tỷ lệ 0 thì thay bằng số rất nhỏ
    expected_share = np.where(expected_share == 0, EPS, expected_share)
    actual_share = np.where(actual_share == 0, EPS, actual_share)

    # Bước 6: áp công thức PSI
    return float(np.sum((actual_share - expected_share) * np.log(actual_share / expected_share)))


def mean_shift_z(expected, actual) -> float | None:
    """
    |trung bình mới - trung bình baseline| / độ lệch chuẩn của baseline.
    Trả về None nếu không đủ dữ liệu để tính.
    """
    expected = np.asarray(expected, dtype="float64")
    actual = np.asarray(actual, dtype="float64")
    expected = expected[np.isfinite(expected)]
    actual = actual[np.isfinite(actual)]
    if len(expected) < 2 or len(actual) == 0:
        return None

    baseline_std = float(np.std(expected, ddof=1))
    mean_difference = abs(float(np.mean(actual)) - float(np.mean(expected)))
    if baseline_std == 0:
        # Baseline là hằng số: trung bình không đổi thì 0, đổi thì vô cùng lớn
        if mean_difference == 0:
            return 0.0
        return math.inf
    return mean_difference / baseline_std


def read_column(ctx, table_sql: str, feature: str) -> np.ndarray:
    """Đọc một cột thành mảng số thực; ô trống (null) thành NaN."""
    rows = ctx.conn.execute(f'SELECT "{feature}"::double precision FROM {table_sql}').fetchall()
    values = []
    for (value,) in rows:
        if value is None:
            values.append(np.nan)
        else:
            values.append(value)
    return np.array(values, dtype="float64")


def drift_checks(ctx) -> list:
    """Tính psi, mean_shift_z và mean cho mọi feature số (không tính cho feature phân loại)."""
    # Chọn các feature cần tính drift
    features_to_check = []
    for feature, spec in ctx.features.items():
        if feature not in ctx.usable:
            continue
        if not is_numeric(spec["type"]):
            continue
        if spec.get("categorical"):
            continue
        if not spec.get("drift", True):
            continue
        features_to_check.append(feature)
    if not features_to_check:
        return []

    psi_cfg = ctx.cfg("psi")
    z_cfg = ctx.cfg("mean_shift_z")
    baseline_sql = ctx.baseline_table()
    metrics = []

    # Chưa có baseline: ghi metric rỗng ở trạng thái info
    if baseline_sql is None:
        for feature in features_to_check:
            metrics.append(
                new_metric(
                    ctx,
                    "drift",
                    "psi",
                    None,
                    INFO,
                    feature=feature,
                    warn=psi_cfg["warn"],
                    fail=psi_cfg["fail"],
                    relative=True,
                    detail="no baseline",
                )
            )
            metrics.append(
                new_metric(
                    ctx,
                    "drift",
                    "mean_shift_z",
                    None,
                    INFO,
                    feature=feature,
                    warn=z_cfg["warn"],
                    fail=z_cfg["fail"],
                    relative=True,
                    detail="no baseline",
                )
            )
        return metrics

    for feature in features_to_check:
        baseline_values = read_column(ctx, baseline_sql, feature)
        current_values = read_column(ctx, ctx.staging_table(), feature)

        # PSI
        psi_value = psi(baseline_values, current_values, int(psi_cfg.get("bins", 10)))
        if math.isnan(psi_value):
            psi_value = None
        metrics.append(
            new_metric(
                ctx,
                "drift",
                "psi",
                psi_value,
                grade(psi_value, psi_cfg["warn"], psi_cfg["fail"]),
                feature=feature,
                warn=psi_cfg["warn"],
                fail=psi_cfg["fail"],
                relative=True,
            )
        )

        # Mean shift (vô cùng lớn thì ghi 1e9 vì cơ sở dữ liệu không lưu được vô cực)
        z_value = mean_shift_z(baseline_values, current_values)
        if z_value is not None and math.isinf(z_value):
            z_value = 1e9

        if np.isfinite(current_values).any():
            current_mean = float(np.nanmean(current_values))
        else:
            current_mean = None

        metrics.append(
            new_metric(
                ctx,
                "drift",
                "mean_shift_z",
                z_value,
                grade(z_value, z_cfg["warn"], z_cfg["fail"]),
                feature=feature,
                warn=z_cfg["warn"],
                fail=z_cfg["fail"],
                relative=True,
                detail=None if current_mean is None else f"mean={current_mean:.6g}",
            )
        )

        # Trung bình: chỉ ghi nhận, để vẽ biểu đồ trên Grafana
        if current_mean is not None:
            metrics.append(new_metric(ctx, "drift", "mean", current_mean, INFO, feature=feature))

    return metrics
