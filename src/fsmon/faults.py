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
import os
from datetime import datetime, timedelta

from fsmon.db import connect, sql_path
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


def load_numbered(con, parquet_file) -> int:
    """
    Nạp file parquet vào một bảng tạm tên `data`, thêm cột `rn` = thứ tự dòng (1, 2, 3...).
    Thứ tự sắp theo hash(client_id) nên lần nào cũng chọn đúng những dòng giống nhau.
    Trả về tổng số dòng.
    """
    con.execute(
        f"""
        CREATE TEMP TABLE data AS
        SELECT *, row_number() OVER (ORDER BY hash(client_id), client_id) AS rn
        FROM read_parquet({sql_path(parquet_file)}, hive_partitioning=false)
        """
    )
    return con.execute("SELECT count(*) FROM data").fetchone()[0]


def save_query(con, query: str, parquet_file) -> None:
    """Ghi kết quả của câu SELECT đè lên file parquet (qua file tạm)."""
    temp_file = parquet_file.with_suffix(".parquet.tmp")
    con.execute(f"COPY ({query}) TO {sql_path(temp_file)} (FORMAT parquet)")
    os.replace(temp_file, parquet_file)


def inject(settings, store, snapshot_ts: datetime, fault: str, view=None, feature=None) -> str:
    """Tiêm một lỗi vào snapshot đang nằm trong staging/. Trả về nhãn lỗi, ví dụ 'shift:customer_activity_30d.amount_sum_30d'."""
    if fault not in FAULTS:
        raise ValueError(f"fault không hợp lệ: {fault}; chọn một trong {sorted(FAULTS)}")

    default_view, default_feature, _ = FAULTS[fault]
    view = view or default_view
    feature = feature or default_feature

    folder = settings.staging_snapshot_dir(snapshot_ts)
    manifest = read_manifest(folder)
    parquet_file = folder / f"{view}.parquet" if view else None
    col = f'"{feature}"' if feature else None  # tên cột trong SQL

    if fault == "stale":
        # Lùi thời điểm giao dịch mới nhất của nguồn đi 3 ngày (chỉ sửa manifest, không sửa dữ liệu)
        newest = datetime.fromisoformat(manifest["source_max_event_ts"])
        manifest["source_max_event_ts"] = (newest - timedelta(days=3)).isoformat()
    else:
        con = connect(settings)
        total_rows = load_numbered(con, parquet_file)

        if fault == "null_spike":
            # 30% dòng đầu (theo thứ tự hash) bị đặt null
            n = math.ceil(0.30 * total_rows)
            query = f"SELECT * EXCLUDE (rn) REPLACE (CASE WHEN rn <= {n} THEN NULL ELSE {col} END AS {col}) FROM data"
        elif fault == "schema_drop":
            # Xóa hẳn cột
            query = f"SELECT * EXCLUDE (rn, {col}) FROM data"
        elif fault == "duplicate_keys":
            # Giữ mọi dòng, rồi chép thêm 5% dòng đầu một lần nữa
            n = math.ceil(0.05 * total_rows)
            query = f"SELECT * EXCLUDE (rn) FROM data UNION ALL SELECT * EXCLUDE (rn) FROM data WHERE rn <= {n}"
        elif fault == "shift":
            # Nhân cả cột với 3
            query = f"SELECT * EXCLUDE (rn) REPLACE ({col} * 3 AS {col}) FROM data"
        elif fault == "out_of_range":
            # 5% dòng đầu nhận giá trị 1,5 (ngoài miền [0, 1])
            n = math.ceil(0.05 * total_rows)
            query = f"SELECT * EXCLUDE (rn) REPLACE (CASE WHEN rn <= {n} THEN 1.5 ELSE {col} END AS {col}) FROM data"
        else:  # row_drop
            # Bỏ 60% dòng đầu
            n = math.ceil(0.60 * total_rows)
            query = f"SELECT * EXCLUDE (rn) FROM data WHERE rn > {n}"

        save_query(con, query, parquet_file)
        con.close()

    # Nhãn lỗi để hiện trên dashboard
    if view and feature:
        label = f"{fault}:{view}.{feature}"
    elif view:
        label = f"{fault}:{view}"
    else:
        label = fault

    manifest["fault"] = label
    write_manifest(folder, manifest)
    if store is not None and manifest.get("run_id"):
        store.update_run(manifest["run_id"], fault=label)

    log.warning("đã tiêm lỗi %s vào snapshot %s", label, f"{snapshot_ts:%Y-%m-%d}")
    return label
