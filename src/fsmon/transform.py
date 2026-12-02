"""
Bước TRANSFORM: tính feature cho một snapshot.

Đầu vào : các file Parquet trong data/raw/ (giao dịch, khách hàng, thẻ)
Đầu ra  : data/staging/snapshot_ts=YYYY-MM-DD/<tên view>.parquet  (4 file)
          + manifest.json (ghi chú của lần chạy này)

Quy tắc quan trọng nhất: feature của mốc T chỉ được dùng giao dịch có thời gian < T.
Nếu dùng dữ liệu tương lai, mô hình sẽ "nhìn trộm đáp án" khi train.

Mỗi feature view có một hàm SQL riêng bên dưới:
  - sql_customer_profile()       : hồ sơ khách hàng và thẻ
  - sql_customer_activity_7d()   : hoạt động 7 ngày gần nhất
  - sql_customer_activity_30d()  : hoạt động 30 ngày gần nhất
  - sql_customer_rfm_90d()       : recency / frequency / monetary 90 ngày

Cả 4 view dùng chung một "quần thể": khách có ít nhất 1 giao dịch trong 90 ngày trước T.
"""

import json
import logging
import shutil
from datetime import UTC, datetime
from pathlib import Path

from fsmon.db import connect, sql_path

log = logging.getLogger(__name__)

MANIFEST_FILE = "manifest.json"


def timestamp_sql(dt: datetime) -> str:
    """Viết một datetime thành hằng số thời gian trong SQL, ví dụ TIMESTAMP '2019-10-01 00:00:00'."""
    return f"TIMESTAMP '{dt:%Y-%m-%d %H:%M:%S}'"


# ============================================================================
# SQL của từng feature view
#
# Các tham số chung:
#   raw         : thư mục data/raw
#   T           : mốc snapshot (chuỗi SQL, ví dụ TIMESTAMP '2019-10-01 00:00:00')
#   created     : thời điểm chạy transform (chuỗi SQL)
#   active_days : số ngày để xác định quần thể (90)
# ============================================================================


def sql_customer_profile(raw: Path, T: str, created: str, active_days: int) -> str:
    """Hồ sơ khách hàng (users) + tổng hợp các thẻ (cards) mở trước T."""
    transactions = sql_path(raw / "transactions.parquet")
    users = sql_path(raw / "users.parquet")
    cards = sql_path(raw / "cards.parquet")
    return f"""
    WITH
    -- Giao dịch trong 90 ngày trước T (không lấy giao dịch từ T trở đi)
    recent_transactions AS (
        SELECT * FROM read_parquet({transactions})
        WHERE event_ts >= {T} - INTERVAL {active_days} DAY
          AND event_ts < {T}
    ),
    -- Quần thể: những khách có giao dịch trong 90 ngày đó
    population AS (
        SELECT DISTINCT client_id FROM recent_transactions
    ),
    -- Tổng hợp thẻ của mỗi khách: chỉ tính thẻ đã mở trước T
    card_summary AS (
        SELECT
            client_id,
            count(*)                                           AS card_cnt,
            sum(credit_limit)                                  AS total_credit_limit,
            avg(date_diff('day', acct_open_ts, {T}) / 365.25)  AS avg_card_age_years
        FROM read_parquet({cards})
        WHERE acct_open_ts < {T}
        GROUP BY client_id
    )
    SELECT
        CAST(u.client_id AS BIGINT)                   AS client_id,
        CAST({T} AS TIMESTAMPTZ)                      AS event_timestamp,
        CAST({created} AS TIMESTAMPTZ)                AS created_timestamp,
        CAST(u.current_age AS BIGINT)                 AS current_age,
        CAST(u.credit_score AS BIGINT)                AS credit_score,
        u.yearly_income                               AS yearly_income,
        u.total_debt                                  AS total_debt,
        -- tỷ lệ nợ trên thu nhập; để trống nếu thu nhập bằng 0
        CASE WHEN u.yearly_income > 0 THEN u.total_debt / u.yearly_income END AS debt_to_income,
        CAST(u.num_credit_cards AS BIGINT)            AS num_credit_cards,
        -- khách chưa có thẻ nào mở trước T thì tính là 0
        CAST(coalesce(c.card_cnt, 0) AS BIGINT)            AS card_cnt,
        CAST(coalesce(c.total_credit_limit, 0) AS DOUBLE)  AS total_credit_limit,
        CAST(coalesce(c.avg_card_age_years, 0) AS DOUBLE)  AS avg_card_age_years,
        u.gender                                      AS gender
    FROM read_parquet({users}) AS u
    JOIN population USING (client_id)
    LEFT JOIN card_summary AS c USING (client_id)
    ORDER BY client_id
    """


def sql_customer_activity_7d(raw: Path, T: str, created: str, active_days: int) -> str:
    """Hoạt động giao dịch trong 7 ngày trước T."""
    transactions = sql_path(raw / "transactions.parquet")
    return f"""
    WITH
    recent_transactions AS (
        SELECT * FROM read_parquet({transactions})
        WHERE event_ts >= {T} - INTERVAL {active_days} DAY
          AND event_ts < {T}
    ),
    population AS (
        SELECT DISTINCT client_id FROM recent_transactions
    ),
    -- Chỉ giữ giao dịch trong 7 ngày trước T
    last_7_days AS (
        SELECT * FROM recent_transactions
        WHERE event_ts >= {T} - INTERVAL 7 DAY
    ),
    -- Tổng hợp theo từng khách
    per_client AS (
        SELECT
            client_id,
            count(*)                                    AS txn_cnt,
            sum(amount)                                 AS amount_sum,
            avg(amount)                                 AS amount_mean,
            max(amount)                                 AS amount_max,
            count(*) FILTER (WHERE amount < 0)          AS refund_cnt,
            avg(CASE WHEN channel = 'Online Transaction' THEN 1.0 ELSE 0.0 END) AS online_rate,
            avg(CASE WHEN channel = 'Chip Transaction' THEN 1.0 ELSE 0.0 END)   AS chip_rate,
            count(*) FILTER (WHERE errors IS NOT NULL)  AS error_cnt,
            count(DISTINCT merchant_id)                 AS distinct_merchant_cnt
        FROM last_7_days
        GROUP BY client_id
    )
    -- LEFT JOIN: khách trong quần thể nhưng không giao dịch 7 ngày qua vẫn có 1 dòng
    SELECT
        CAST(p.client_id AS BIGINT)                          AS client_id,
        CAST({T} AS TIMESTAMPTZ)                             AS event_timestamp,
        CAST({created} AS TIMESTAMPTZ)                       AS created_timestamp,
        CAST(coalesce(a.txn_cnt, 0) AS BIGINT)               AS txn_cnt_7d,
        CAST(coalesce(a.amount_sum, 0) AS DOUBLE)            AS amount_sum_7d,
        CAST(a.amount_mean AS DOUBLE)                        AS amount_mean_7d,
        CAST(a.amount_max AS DOUBLE)                         AS amount_max_7d,
        CAST(coalesce(a.refund_cnt, 0) AS BIGINT)            AS refund_cnt_7d,
        CAST(a.online_rate AS DOUBLE)                        AS online_txn_rate_7d,
        CAST(a.chip_rate AS DOUBLE)                          AS chip_txn_rate_7d,
        CAST(coalesce(a.error_cnt, 0) AS BIGINT)             AS error_cnt_7d,
        CAST(coalesce(a.distinct_merchant_cnt, 0) AS BIGINT) AS distinct_merchant_cnt_7d
    FROM population AS p
    LEFT JOIN per_client AS a USING (client_id)
    ORDER BY client_id
    """


def sql_customer_activity_30d(raw: Path, T: str, created: str, active_days: int) -> str:
    """Hoạt động giao dịch trong 30 ngày trước T."""
    transactions = sql_path(raw / "transactions.parquet")
    return f"""
    WITH
    recent_transactions AS (
        SELECT * FROM read_parquet({transactions})
        WHERE event_ts >= {T} - INTERVAL {active_days} DAY
          AND event_ts < {T}
    ),
    population AS (
        SELECT DISTINCT client_id FROM recent_transactions
    ),
    -- Chỉ giữ giao dịch trong 30 ngày trước T
    last_30_days AS (
        SELECT * FROM recent_transactions
        WHERE event_ts >= {T} - INTERVAL 30 DAY
    ),
    per_client AS (
        SELECT
            client_id,
            count(*)                                  AS txn_cnt,
            sum(amount)                               AS amount_sum,
            avg(amount)                               AS amount_mean,
            stddev_samp(amount)                       AS amount_std,
            count(*) FILTER (WHERE amount < 0)        AS refund_cnt,
            avg(CASE WHEN errors IS NOT NULL THEN 1.0 ELSE 0.0 END)             AS error_rate,
            avg(CASE WHEN channel = 'Online Transaction' THEN 1.0 ELSE 0.0 END) AS online_rate,
            count(DISTINCT mcc)                       AS distinct_mcc_cnt
        FROM last_30_days
        GROUP BY client_id
    ),
    -- Đếm số giao dịch theo (khách, mã ngành hàng MCC)
    mcc_count AS (
        SELECT client_id, mcc, count(*) AS n
        FROM last_30_days
        GROUP BY client_id, mcc
    ),
    -- MCC dùng nhiều nhất của mỗi khách.
    -- Nếu 2 mã bằng số lần, lấy mã nhỏ hơn (để chạy lại luôn ra cùng kết quả):
    -- điểm = n * 100000 - mcc, nên số lần lớn hơn thắng, bằng nhau thì mã nhỏ hơn thắng.
    top_mcc AS (
        SELECT client_id, arg_max(mcc, n * 100000 - mcc) AS top_mcc
        FROM mcc_count
        GROUP BY client_id
    )
    SELECT
        CAST(p.client_id AS BIGINT)                      AS client_id,
        CAST({T} AS TIMESTAMPTZ)                         AS event_timestamp,
        CAST({created} AS TIMESTAMPTZ)                   AS created_timestamp,
        CAST(coalesce(a.txn_cnt, 0) AS BIGINT)           AS txn_cnt_30d,
        CAST(coalesce(a.amount_sum, 0) AS DOUBLE)        AS amount_sum_30d,
        CAST(a.amount_mean AS DOUBLE)                    AS amount_mean_30d,
        CAST(a.amount_std AS DOUBLE)                     AS amount_std_30d,
        CAST(coalesce(a.refund_cnt, 0) AS BIGINT)        AS refund_cnt_30d,
        CAST(a.error_rate AS DOUBLE)                     AS error_rate_30d,
        CAST(a.online_rate AS DOUBLE)                    AS online_txn_rate_30d,
        CAST(coalesce(a.distinct_mcc_cnt, 0) AS BIGINT)  AS distinct_mcc_cnt_30d,
        CAST(m.top_mcc AS BIGINT)                        AS top_mcc_30d
    FROM population AS p
    LEFT JOIN per_client AS a USING (client_id)
    LEFT JOIN top_mcc AS m USING (client_id)
    ORDER BY client_id
    """


def sql_customer_rfm_90d(raw: Path, T: str, created: str, active_days: int) -> str:
    """Recency, frequency, monetary trong 90 ngày trước T."""
    transactions = sql_path(raw / "transactions.parquet")
    return f"""
    WITH
    recent_transactions AS (
        SELECT * FROM read_parquet({transactions})
        WHERE event_ts >= {T} - INTERVAL {active_days} DAY
          AND event_ts < {T}
    )
    SELECT
        CAST(client_id AS BIGINT)                AS client_id,
        CAST({T} AS TIMESTAMPTZ)                 AS event_timestamp,
        CAST({created} AS TIMESTAMPTZ)           AS created_timestamp,
        -- Recency: số ngày (có phần lẻ) từ giao dịch cuối cùng tới T
        CAST(date_diff('second', max(event_ts), {T}) / 86400.0 AS DOUBLE) AS days_since_last_txn,
        -- Frequency: số giao dịch
        CAST(count(*) AS BIGINT)                 AS txn_cnt_90d,
        -- Monetary: tổng tiền
        CAST(sum(amount) AS DOUBLE)              AS amount_sum_90d,
        CAST(avg(amount) AS DOUBLE)              AS avg_ticket_90d,
        -- số ngày khác nhau có giao dịch
        CAST(count(DISTINCT CAST(event_ts AS DATE)) AS BIGINT) AS active_days_90d
    FROM recent_transactions
    GROUP BY client_id
    ORDER BY client_id
    """


# Tên view -> hàm sinh SQL tương ứng
VIEW_SQL_FUNCTIONS = {
    "customer_profile": sql_customer_profile,
    "customer_activity_7d": sql_customer_activity_7d,
    "customer_activity_30d": sql_customer_activity_30d,
    "customer_rfm_90d": sql_customer_rfm_90d,
}


# ============================================================================
# Chạy transform
# ============================================================================


def transform(settings, snapshot_ts: datetime, run_id: str | None = None) -> dict:
    """
    Tính cả 4 feature view cho mốc snapshot_ts và ghi ra thư mục staging.
    Nếu thư mục staging của mốc này đã có (chạy lại), nó bị xóa và tính lại từ đầu.
    Trả về nội dung manifest.
    """
    # 1. Chuẩn bị thư mục đầu ra (xóa kết quả cũ nếu có)
    output_dir = settings.staging_snapshot_dir(snapshot_ts)
    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True)

    # 2. Thời điểm chạy transform (UTC, không kèm múi giờ), ghi vào cột created_timestamp
    created_at = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    T = timestamp_sql(snapshot_ts)
    created = timestamp_sql(created_at)

    con = connect(settings)
    raw = settings.raw_dir

    # 3. Thời điểm giao dịch mới nhất trước T (dùng để đo độ tươi của nguồn ở bước audit)
    transactions = sql_path(raw / "transactions.parquet")
    newest_event = con.execute(
        f"SELECT max(event_ts) FROM read_parquet({transactions}) WHERE event_ts < {T}"
    ).fetchone()[0]

    # 4. Tính từng view và ghi ra file Parquet
    views_info = {}
    for view_name in settings.views:
        make_sql = VIEW_SQL_FUNCTIONS[view_name]
        query = make_sql(raw, T, created, settings.active_window_days)
        output_file = output_dir / f"{view_name}.parquet"
        con.execute(f"COPY ({query}) TO {sql_path(output_file)} (FORMAT parquet, COMPRESSION zstd)")

        row_count = con.execute(f"SELECT count(*) FROM read_parquet({sql_path(output_file)})").fetchone()[0]
        views_info[view_name] = {"rows": row_count, "path": output_file.name}
        log.info("transform %s %s: %d dòng", f"{snapshot_ts:%Y-%m-%d}", view_name, row_count)
    con.close()

    # 5. Ghi manifest: các bước sau (audit, publish, report) đọc file này
    manifest = {
        "snapshot_ts": snapshot_ts.isoformat(),
        "run_id": run_id,
        "created_at": created_at.isoformat(),
        "source_max_event_ts": newest_event.isoformat() if newest_event else None,
        "views": views_info,
    }
    write_manifest(output_dir, manifest)
    return manifest


def read_manifest(snapshot_dir: Path) -> dict:
    """Đọc manifest.json của một snapshot."""
    with open(snapshot_dir / MANIFEST_FILE, encoding="utf-8") as f:
        return json.load(f)


def write_manifest(snapshot_dir: Path, manifest: dict) -> None:
    """
    Ghi manifest.json một cách an toàn:
    ghi ra file tạm trước, xong mới đổi tên đè lên file thật.
    Nhờ vậy không bao giờ có file manifest bị ghi dở nửa chừng.
    """
    temp_file = snapshot_dir / (MANIFEST_FILE + ".tmp")
    with open(temp_file, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False, default=str)
    temp_file.replace(snapshot_dir / MANIFEST_FILE)
