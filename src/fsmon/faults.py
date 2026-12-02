"""
Tiêm lỗi vào một snapshot (dùng cho demo và test).

Lỗi được tiêm SAU bước transform và TRƯỚC bước audit, giống như dữ liệu bị hỏng thật.
Mục đích: chứng minh cổng chất lượng bắt được lỗi.

Các loại lỗi:
  null_spike     : đặt null cho 30% dòng của một feature      -> null_rate fail
  schema_drop    : xóa một cột                                -> schema_match fail
  duplicate_keys : nhân đôi 5% số dòng                        -> key_duplicate_rate fail
  shift          : nhân một feature với 3                     -> psi vượt ngưỡng (chỉ cảnh báo)
  out_of_range   : đặt 5% giá trị bằng 1,5 (miền là [0, 1])    -> out_of_range_rate fail
  row_drop       : xóa 60% số dòng                            -> row_count_change, entity_coverage fail
  stale          : giả vờ nguồn ngừng cập nhật 3 ngày          -> freshness_lag fail
"""

import logging
import math
from datetime import datetime, timedelta

from fsmon.db import connect, execute, query_value
from fsmon.transform import read_manifest, write_manifest

log = logging.getLogger(__name__)

# Tên lỗi -> (view mặc định, feature mặc định, mô tả)
FAULTS = {
    "null_spike": ("customer_activity_7d", "amount_mean_7d", "đặt null thêm 30 điểm phần trăm dòng -> null_rate fail"),
    "schema_drop": ("customer_activity_30d", "amount_std_30d", "bỏ một cột -> schema_match fail"),
    "duplicate_keys": ("customer_rfm_90d", None, "nhân đôi 5% entity -> key_duplicate_rate fail"),
    "shift": (
        "customer_activity_30d",
        "amount_sum_30d",
        "nhân feature với 3 -> psi vượt ngưỡng, vẫn publish (advisory)",
    ),
    "out_of_range": ("customer_activity_7d", "online_txn_rate_7d", "đặt 5% giá trị = 1.5 -> out_of_range_rate fail"),
    "row_drop": ("customer_activity_7d", None, "bỏ 60% dòng -> row_count_change và entity_coverage fail"),
    "stale": (None, None, "nguồn ngừng cập nhật 3 ngày -> freshness_lag fail"),
}


def pick_rows(table: str, count: int) -> str:
    """
    SQL chọn `count` khách hàng đầu tiên của bảng, sắp theo md5(client_id).
    Thứ tự này cố định, nên lần nào cũng chọn đúng những dòng giống nhau.
    """
    return f"SELECT client_id FROM {table} ORDER BY md5(client_id::text), client_id LIMIT {count}"


def inject(settings, store, snapshot_ts: datetime, fault: str, view=None, feature=None) -> str:
    """Tiêm một lỗi vào snapshot đang nằm trong staging. Trả về nhãn lỗi, ví dụ 'shift:customer_activity_30d.amount_sum_30d'."""
    if fault not in FAULTS:
        raise ValueError(f"fault không hợp lệ: {fault}; chọn một trong {sorted(FAULTS)}")

    default_view, default_feature, _ = FAULTS[fault]
    view = view or default_view
    feature = feature or default_feature

    manifest = read_manifest(settings, snapshot_ts)
    table = settings.staging_table(view, snapshot_ts) if view else None
    col = f'"{feature}"' if feature else None  # tên cột trong SQL

    if fault == "stale":
        # Lùi thời điểm giao dịch mới nhất của nguồn đi 3 ngày (chỉ sửa manifest, không sửa dữ liệu)
        newest = datetime.fromisoformat(manifest["source_max_event_ts"])
        manifest["source_max_event_ts"] = (newest - timedelta(days=3)).isoformat()
    else:
        conn = connect(settings)
        total_rows = query_value(conn, f"SELECT count(*) FROM {table}")

        if fault == "null_spike":
            # 30% số dòng bị đặt null
            n = math.ceil(0.30 * total_rows)
            execute(conn, f"UPDATE {table} SET {col} = NULL WHERE client_id IN ({pick_rows(table, n)})")
        elif fault == "schema_drop":
            # Xóa hẳn cột
            execute(conn, f"ALTER TABLE {table} DROP COLUMN {col}")
        elif fault == "duplicate_keys":
            # Chép thêm một lần nữa 5% số dòng
            n = math.ceil(0.05 * total_rows)
            execute(conn, f"INSERT INTO {table} SELECT * FROM {table} WHERE client_id IN ({pick_rows(table, n)})")
        elif fault == "shift":
            # Nhân cả cột với 3
            execute(conn, f"UPDATE {table} SET {col} = {col} * 3")
        elif fault == "out_of_range":
            # 5% số dòng nhận giá trị 1,5 (ngoài miền [0, 1])
            n = math.ceil(0.05 * total_rows)
            execute(conn, f"UPDATE {table} SET {col} = 1.5 WHERE client_id IN ({pick_rows(table, n)})")
        else:  # row_drop
            # Xóa 60% số dòng
            n = math.ceil(0.60 * total_rows)
            execute(conn, f"DELETE FROM {table} WHERE client_id IN ({pick_rows(table, n)})")

        conn.close()

    # Nhãn lỗi để hiện trên dashboard
    if view and feature:
        label = f"{fault}:{view}.{feature}"
    elif view:
        label = f"{fault}:{view}"
    else:
        label = fault

    manifest["fault"] = label
    write_manifest(settings, snapshot_ts, manifest)
    if store is not None and manifest.get("run_id"):
        store.update_run(manifest["run_id"], fault=label)

    log.warning("đã tiêm lỗi %s vào snapshot %s", label, f"{snapshot_ts:%Y-%m-%d}")
    return label
