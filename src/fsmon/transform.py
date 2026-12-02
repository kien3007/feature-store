"""
Bước TRANSFORM: tính feature cho một snapshot.

Đầu vào : bảng trong schema raw (transactions, users, cards)
Đầu ra  : 4 bảng trong schema staging, mỗi view một bảng, ví dụ
              staging.s20191001_customer_activity_7d
          + một dòng trong bảng staging.snapshot_manifests (ghi chú của lần chạy)

Quy tắc quan trọng nhất: feature của mốc T chỉ được dùng giao dịch có thời gian < T.
Nếu dùng dữ liệu tương lai, mô hình sẽ "nhìn trộm đáp án" khi train.

Mỗi feature view có một hàm SQL riêng bên dưới:
  - sql_customer_profile()       : hồ sơ khách hàng và thẻ
  - sql_customer_activity_7d()   : hoạt động 7 ngày gần nhất
  - sql_customer_activity_30d()  : hoạt động 30 ngày gần nhất
  - sql_customer_rfm_90d()       : recency / frequency / monetary 90 ngày

Cả 4 view dùng chung một "quần thể": khách có ít nhất 1 giao dịch trong 90 ngày trước T.
Mọi câu SQL chạy ngay trong PostgreSQL.
"""

import json
import logging
from datetime import UTC, datetime

from fsmon.db import connect, create_schemas, execute, query_rows, query_value, timestamp_sql
from fsmon.store import as_utc

log = logging.getLogger(__name__)


# ============================================================================
# SQL của từng feature view
#
# Các tham số chung:
#   settings    : để lấy tên bảng raw
#   T           : mốc snapshot (chuỗi SQL, ví dụ TIMESTAMP '2019-10-01 00:00:00')
#   created     : thời điểm chạy transform (chuỗi SQL)
#   active_days : số ngày để xác định quần thể (90)
# ============================================================================


def sql_customer_profile(settings, T: str, created: str, active_days: int) -> str:
    """Hồ sơ khách hàng (users) + tổng hợp các thẻ (cards) mở trước T."""
    transactions = settings.raw_table("transactions")
    users = settings.raw_table("users")
    cards = settings.raw_table("cards")
    return f"""
    WITH
    -- Giao dịch trong 90 ngày trước T (không lấy giao dịch từ T trở đi)
    recent_transactions AS (
        SELECT * FROM {transactions}
        WHERE event_ts >= {T} - INTERVAL '{active_days} days'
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
            count(*)           AS card_cnt,
            sum(credit_limit)  AS total_credit_limit,
            -- tuổi thẻ (năm) = số ngày từ lúc mở thẻ tới T / 365.25
            avg((CAST({T} AS date) - CAST(acct_open_ts AS date))::double precision / 365.25) AS avg_card_age_years
        FROM {cards}
        WHERE acct_open_ts < {T}
        GROUP BY client_id
    )
    SELECT
        u.client_id::bigint                              AS client_id,
        CAST({T} AS timestamptz)                         AS event_timestamp,
        CAST({created} AS timestamptz)                   AS created_timestamp,
        u.current_age::bigint                            AS current_age,
        u.credit_score::bigint                           AS credit_score,
        u.yearly_income                                  AS yearly_income,
        u.total_debt                                     AS total_debt,
        -- tỷ lệ nợ trên thu nhập; để trống nếu thu nhập bằng 0
        CASE WHEN u.yearly_income > 0 THEN u.total_debt / u.yearly_income END AS debt_to_income,
        u.num_credit_cards::bigint                       AS num_credit_cards,
        -- khách chưa có thẻ nào mở trước T thì tính là 0
        coalesce(c.card_cnt, 0)::bigint                      AS card_cnt,
        coalesce(c.total_credit_limit, 0)::double precision  AS total_credit_limit,
        coalesce(c.avg_card_age_years, 0)::double precision  AS avg_card_age_years,
        u.gender                                         AS gender
    FROM {users} AS u
    JOIN population USING (client_id)
    LEFT JOIN card_summary AS c USING (client_id)
    ORDER BY client_id
    """


def sql_customer_activity_7d(settings, T: str, created: str, active_days: int) -> str:
    """Hoạt động giao dịch trong 7 ngày trước T."""
    transactions = settings.raw_table("transactions")
    return f"""
    WITH
    recent_transactions AS (
        SELECT * FROM {transactions}
        WHERE event_ts >= {T} - INTERVAL '{active_days} days'
          AND event_ts < {T}
    ),
    population AS (
        SELECT DISTINCT client_id FROM recent_transactions
    ),
    -- Chỉ giữ giao dịch trong 7 ngày trước T
    last_7_days AS (
        SELECT * FROM recent_transactions
        WHERE event_ts >= {T} - INTERVAL '7 days'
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
            avg(CASE WHEN channel = 'Online Transaction' THEN 1.0 ELSE 0.0 END::double precision) AS online_rate,
            avg(CASE WHEN channel = 'Chip Transaction' THEN 1.0 ELSE 0.0 END::double precision)   AS chip_rate,
            count(*) FILTER (WHERE errors IS NOT NULL)  AS error_cnt,
            count(DISTINCT merchant_id)                 AS distinct_merchant_cnt
        FROM last_7_days
        GROUP BY client_id
    )
    -- LEFT JOIN: khách trong quần thể nhưng không giao dịch 7 ngày qua vẫn có 1 dòng
    SELECT
        p.client_id::bigint                                  AS client_id,
        CAST({T} AS timestamptz)                             AS event_timestamp,
        CAST({created} AS timestamptz)                       AS created_timestamp,
        coalesce(a.txn_cnt, 0)::bigint                       AS txn_cnt_7d,
        coalesce(a.amount_sum, 0)::double precision          AS amount_sum_7d,
        a.amount_mean::double precision                      AS amount_mean_7d,
        a.amount_max::double precision                       AS amount_max_7d,
        coalesce(a.refund_cnt, 0)::bigint                    AS refund_cnt_7d,
        a.online_rate::double precision                      AS online_txn_rate_7d,
        a.chip_rate::double precision                        AS chip_txn_rate_7d,
        coalesce(a.error_cnt, 0)::bigint                     AS error_cnt_7d,
        coalesce(a.distinct_merchant_cnt, 0)::bigint         AS distinct_merchant_cnt_7d
    FROM population AS p
    LEFT JOIN per_client AS a USING (client_id)
    ORDER BY client_id
    """


def sql_customer_activity_30d(settings, T: str, created: str, active_days: int) -> str:
    """Hoạt động giao dịch trong 30 ngày trước T."""
    transactions = settings.raw_table("transactions")
    return f"""
    WITH
    recent_transactions AS (
        SELECT * FROM {transactions}
        WHERE event_ts >= {T} - INTERVAL '{active_days} days'
          AND event_ts < {T}
    ),
    population AS (
        SELECT DISTINCT client_id FROM recent_transactions
    ),
    -- Chỉ giữ giao dịch trong 30 ngày trước T
    last_30_days AS (
        SELECT * FROM recent_transactions
        WHERE event_ts >= {T} - INTERVAL '30 days'
    ),
    per_client AS (
        SELECT
            client_id,
            count(*)                                  AS txn_cnt,
            sum(amount)                               AS amount_sum,
            avg(amount)                               AS amount_mean,
            stddev_samp(amount)                       AS amount_std,
            count(*) FILTER (WHERE amount < 0)        AS refund_cnt,
            avg(CASE WHEN errors IS NOT NULL THEN 1.0 ELSE 0.0 END::double precision)             AS error_rate,
            avg(CASE WHEN channel = 'Online Transaction' THEN 1.0 ELSE 0.0 END::double precision) AS online_rate,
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
    -- MCC dùng nhiều nhất của mỗi khách: sắp theo số lần giảm dần, lấy dòng đầu tiên.
    -- Nếu 2 mã bằng số lần, lấy mã nhỏ hơn (để chạy lại luôn ra cùng kết quả).
    top_mcc AS (
        SELECT DISTINCT ON (client_id) client_id, mcc AS top_mcc
        FROM mcc_count
        ORDER BY client_id, n DESC, mcc ASC
    )
    SELECT
        p.client_id::bigint                              AS client_id,
        CAST({T} AS timestamptz)                         AS event_timestamp,
        CAST({created} AS timestamptz)                   AS created_timestamp,
        coalesce(a.txn_cnt, 0)::bigint                   AS txn_cnt_30d,
        coalesce(a.amount_sum, 0)::double precision      AS amount_sum_30d,
        a.amount_mean::double precision                  AS amount_mean_30d,
        a.amount_std::double precision                   AS amount_std_30d,
        coalesce(a.refund_cnt, 0)::bigint                AS refund_cnt_30d,
        a.error_rate::double precision                   AS error_rate_30d,
        a.online_rate::double precision                  AS online_txn_rate_30d,
        coalesce(a.distinct_mcc_cnt, 0)::bigint          AS distinct_mcc_cnt_30d,
        m.top_mcc::bigint                                AS top_mcc_30d
    FROM population AS p
    LEFT JOIN per_client AS a USING (client_id)
    LEFT JOIN top_mcc AS m USING (client_id)
    ORDER BY client_id
    """


def sql_customer_rfm_90d(settings, T: str, created: str, active_days: int) -> str:
    """Recency, frequency, monetary trong 90 ngày trước T."""
    transactions = settings.raw_table("transactions")
    return f"""
    WITH
    recent_transactions AS (
        SELECT * FROM {transactions}
        WHERE event_ts >= {T} - INTERVAL '{active_days} days'
          AND event_ts < {T}
    )
    SELECT
        client_id::bigint                        AS client_id,
        CAST({T} AS timestamptz)                 AS event_timestamp,
        CAST({created} AS timestamptz)           AS created_timestamp,
        -- Recency: số ngày (có phần lẻ) từ giao dịch cuối cùng tới T
        EXTRACT(EPOCH FROM ({T} - max(event_ts)))::double precision / 86400.0 AS days_since_last_txn,
        -- Frequency: số giao dịch
        count(*)::bigint                         AS txn_cnt_90d,
        -- Monetary: tổng tiền
        sum(amount)::double precision            AS amount_sum_90d,
        avg(amount)::double precision            AS avg_ticket_90d,
        -- số ngày khác nhau có giao dịch
        count(DISTINCT CAST(event_ts AS date))::bigint AS active_days_90d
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
    Tính cả 4 feature view cho mốc snapshot_ts và ghi vào schema staging.
    Nếu bảng staging của mốc này đã có (chạy lại), nó bị xóa và tính lại từ đầu.
    Trả về nội dung manifest.
    """
    conn = connect(settings)
    create_schemas(settings, conn)

    # 1. Thời điểm chạy transform (UTC), ghi vào cột created_timestamp
    created_at = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    T = timestamp_sql(snapshot_ts)
    created = timestamp_sql(created_at)

    # 2. Thời điểm giao dịch mới nhất trước T (dùng để đo độ tươi của nguồn ở bước audit)
    newest_event = query_value(
        conn, f"SELECT max(event_ts) FROM {settings.raw_table('transactions')} WHERE event_ts < {T}"
    )

    # 3. Tính từng view: xóa bảng cũ (nếu chạy lại) rồi tạo bảng mới từ câu SQL
    views_info = {}
    for view_name in settings.views:
        table = settings.staging_table(view_name, snapshot_ts)
        make_sql = VIEW_SQL_FUNCTIONS[view_name]
        query = make_sql(settings, T, created, settings.active_window_days)

        execute(conn, f"DROP TABLE IF EXISTS {table}")
        execute(conn, f"CREATE TABLE {table} AS {query}")

        row_count = query_value(conn, f"SELECT count(*) FROM {table}")
        views_info[view_name] = {"rows": row_count, "table": table}
        log.info("transform %s %s: %d dòng", f"{snapshot_ts:%Y-%m-%d}", view_name, row_count)
    conn.close()

    # 4. Ghi manifest: các bước sau (audit, publish, report) đọc lại thông tin này
    manifest = {
        "snapshot_ts": snapshot_ts.isoformat(),
        "run_id": run_id,
        "created_at": created_at.isoformat(),
        "source_max_event_ts": newest_event.isoformat() if newest_event else None,
        "views": views_info,
    }
    write_manifest(settings, snapshot_ts, manifest, area="staging")
    return manifest


# ============================================================================
# Manifest: ghi chú của từng snapshot, lưu trong bảng staging.snapshot_manifests
# ============================================================================


def read_manifest(settings, snapshot_ts: datetime) -> dict:
    """Đọc manifest của một snapshot. Báo lỗi nếu snapshot chưa được transform."""
    conn = connect(settings)
    rows = query_rows(
        conn,
        f"SELECT manifest FROM {settings.manifest_table()} WHERE snapshot_ts = %s",
        (as_utc(snapshot_ts),),
    )
    conn.close()
    if not rows:
        raise FileNotFoundError(f"không tìm thấy manifest của snapshot {snapshot_ts:%Y-%m-%d}")
    return rows[0][0]


def manifest_area(settings, snapshot_ts: datetime) -> str | None:
    """Snapshot đang nằm ở đâu: "staging", "quarantine", hoặc None nếu chưa có."""
    conn = connect(settings)
    rows = query_rows(
        conn, f"SELECT area FROM {settings.manifest_table()} WHERE snapshot_ts = %s", (as_utc(snapshot_ts),)
    )
    conn.close()
    if not rows:
        return None
    return rows[0][0]


def write_manifest(settings, snapshot_ts: datetime, manifest: dict, area: str | None = None) -> None:
    """
    Ghi manifest của một snapshot (ghi đè bản cũ).
    area: "staging" hoặc "quarantine"; để None thì giữ nguyên vị trí hiện tại.
    """
    conn = connect(settings)
    if area is None:
        area = query_value(
            conn,
            f"SELECT area FROM {settings.manifest_table()} WHERE snapshot_ts = %s",
            (as_utc(snapshot_ts),),
        )
        if area is None:
            area = "staging"
    execute(
        conn,
        f"""
        INSERT INTO {settings.manifest_table()} (snapshot_ts, area, manifest, updated_at)
        VALUES (%s, %s, %s, now())
        ON CONFLICT (snapshot_ts) DO UPDATE
            SET area = EXCLUDED.area, manifest = EXCLUDED.manifest, updated_at = now()
        """,
        (as_utc(snapshot_ts), area, json.dumps(manifest, ensure_ascii=False, default=str)),
    )
    conn.close()
