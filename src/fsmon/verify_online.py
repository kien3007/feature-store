"""
Bước VERIFY: sau khi publish, kiểm tra online store có trả đúng dữ liệu không.

Cách làm: lấy 300 khách hàng trong published/, hỏi online store giá trị feature của họ,
rồi so từng giá trị. Tỷ lệ khớp dưới 99% là có vấn đề (ví dụ materialize lỗi giữa chừng).
Ngoài ra đo luôn độ trễ khi đọc feature (online_get_p95_ms).
"""

import math
import time

import numpy as np

from fsmon.checks import INFO, grade
from fsmon.db import connect, sql_path
from fsmon.publish import feature_store
from fsmon.store import Metric

# Feature service dùng để đo độ trễ
SERVICE = "customer_risk_v1"


def same_value(online_value, published_value) -> bool:
    """Hai giá trị có bằng nhau không. Số thực thì cho phép sai số rất nhỏ."""
    if online_value is None or published_value is None:
        return online_value is None and published_value is None

    if isinstance(online_value, float) or isinstance(published_value, float):
        both_nan = (
            isinstance(online_value, float)
            and isinstance(published_value, float)
            and math.isnan(online_value)
            and math.isnan(published_value)
        )
        if both_nan:
            return True
        try:
            return math.isclose(float(online_value), float(published_value), rel_tol=1e-9, abs_tol=1e-12)
        except (TypeError, ValueError):
            return False

    return online_value == published_value


def verify(settings, store, run_id: str, snapshot_ts) -> tuple:
    """
    So online store với published/ cho từng feature view.
    Trả về (danh sách Metric, ok). ok = False nghĩa là có view khớp dưới ngưỡng fail.
    """
    serving = store.serving_snapshot()  # snapshot đang phục vụ online
    if serving is None:
        raise RuntimeError("chưa có snapshot nào đang phục vụ online")

    cfg = settings.check_cfg("online_match_rate")
    sample_size = int(settings.pipeline["verify"]["sample_size"])
    feast_store = feature_store(settings)
    con = connect(settings)
    serving_sql = f"TIMESTAMPTZ '{serving:%Y-%m-%d %H:%M:%S}+00'"

    metrics = []
    ok = True
    sample_client_ids = []  # dùng lại để đo độ trễ

    for view, spec in settings.views.items():
        features = list(spec["features"])
        published_file = settings.published_dir / f"{view}.parquet"
        column_list = ", ".join(f'"{feature}"' for feature in features)

        # 1. Lấy mẫu khách hàng từ published/. Sắp theo hash để mẫu cố định (chạy lại ra cùng mẫu).
        published_rows = con.execute(
            f"SELECT client_id, {column_list} "
            f"FROM read_parquet({sql_path(published_file)}, hive_partitioning=false) "
            f"WHERE event_timestamp = {serving_sql} "
            f"ORDER BY hash(client_id, {serving:%Y%m%d}) LIMIT {sample_size}"
        ).fetchall()

        if not published_rows:
            ok = False
            metrics.append(
                Metric(
                    feature_view=view,
                    feature=None,
                    check_name="online",
                    metric_name="online_match_rate",
                    value=None,
                    status="fail",
                    severity=cfg["severity"],
                    warn_threshold=cfg["warn"],
                    fail_threshold=cfg["fail"],
                    detail=f"published không có snapshot {serving}",
                )
            )
            continue

        client_ids = [row[0] for row in published_rows]
        if not sample_client_ids:
            sample_client_ids = client_ids

        # 2. Hỏi online store giá trị của đúng các khách đó
        feature_refs = [f"{view}:{feature}" for feature in features]
        entity_rows = [{"client_id": client_id} for client_id in client_ids]
        online = feast_store.get_online_features(features=feature_refs, entity_rows=entity_rows).to_dict()

        # 3. So từng khách: khớp khi MỌI feature đều bằng nhau
        matched = 0
        first_mismatch = None
        for row_index, row in enumerate(published_rows):
            all_equal = True
            for feature_index, feature in enumerate(features):
                online_value = online[feature][row_index]
                published_value = row[feature_index + 1]  # cột 0 là client_id
                if not same_value(online_value, published_value):
                    all_equal = False
                    if first_mismatch is None:
                        first_mismatch = (
                            f"client_id={row[0]} {feature}: online={online_value!r} published={published_value!r}"
                        )
                    break
            if all_equal:
                matched += 1

        match_rate = matched / len(published_rows)
        status = grade(match_rate, cfg["warn"], cfg["fail"], lower_is_worse=True)
        if status == "fail":
            ok = False

        detail = f"matched={matched}/{len(published_rows)}"
        if first_mismatch:
            detail += f"; first_mismatch: {first_mismatch}"
        metrics.append(
            Metric(
                feature_view=view,
                feature=None,
                check_name="online",
                metric_name="online_match_rate",
                value=match_rate,
                status=status,
                severity=cfg["severity"],
                warn_threshold=cfg["warn"],
                fail_threshold=cfg["fail"],
                baseline_ref=f"published@{serving:%Y-%m-%d}",
                detail=detail,
            )
        )

    # 4. Đo độ trễ: gọi online store cho từng khách một, qua feature service
    latency_samples = int(settings.pipeline["verify"]["latency_samples"])
    service = feast_store.get_feature_service(SERVICE)
    latencies_ms = []
    for client_id in sample_client_ids[:latency_samples]:
        start = time.perf_counter()
        feast_store.get_online_features(features=service, entity_rows=[{"client_id": client_id}])
        latencies_ms.append((time.perf_counter() - start) * 1000)

    if latencies_ms:
        p95 = float(np.percentile(latencies_ms, 95))
        p50 = float(np.percentile(latencies_ms, 50))
        metrics.append(
            Metric(
                feature_view=SERVICE,
                feature=None,
                check_name="ops",
                metric_name="online_get_p95_ms",
                value=p95,
                status=INFO,
                severity="info",
                detail=f"n={len(latencies_ms)}; p50={p50:.2f}ms",
            )
        )

    con.close()
    return metrics, ok
