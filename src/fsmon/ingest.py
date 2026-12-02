"""
Bước INGEST: nạp dữ liệu gốc (CSV, JSON trong thư mục dataset/) vào schema raw của PostgreSQL.

Chỉ cần chạy một lần (hoặc khi có dữ liệu gốc mới). Các bước sau chỉ đọc schema raw.

Cách nạp một file CSV:
  1. tạo bảng tạm mà mọi cột đều là chữ (text)
  2. COPY file CSV vào bảng tạm (COPY là cách nhanh nhất để nạp nhiều dòng vào PostgreSQL)
  3. tạo bảng thật bằng SELECT từ bảng tạm, ép kiểu từng cột:
       - tiền dạng "$1,234.50" -> số 1234.5
       - ngày dạng "09/2002"   -> thời điểm 2002-09-01
       - bỏ cột nhạy cảm (số thẻ, mã CVV)
  4. xóa bảng tạm
"""

import json
import logging

from fsmon.db import connect, create_schemas, execute, query_value

log = logging.getLogger(__name__)


def money_to_number(column: str) -> str:
    """SQL đổi cột tiền dạng chữ ("$1,234.50") thành số (1234.5): bỏ ký tự $ và dấu phẩy."""
    return f"replace(replace({column}, '$', ''), ',', '')::double precision"


def copy_csv(conn, csv_file, load_table: str, columns: list) -> None:
    """Tạo bảng tạm toàn cột text rồi COPY file CSV vào (đọc file từng đoạn 1 MB)."""
    column_list = ", ".join(f"{column} text" for column in columns)
    execute(conn, f"DROP TABLE IF EXISTS {load_table}")
    execute(conn, f"CREATE UNLOGGED TABLE {load_table} ({column_list})")
    with conn.cursor() as cursor:
        with cursor.copy(f"COPY {load_table} FROM STDIN (FORMAT csv, HEADER true)") as copy:
            with open(csv_file, "rb") as f:
                while True:
                    chunk = f.read(1024 * 1024)
                    if not chunk:
                        break
                    copy.write(chunk)


def ingest(settings, with_labels: bool = False) -> dict:
    """Nạp cả 4 nguồn (giao dịch, khách hàng, thẻ, mã ngành hàng). Trả về số dòng mỗi bảng."""
    source = settings.source_dir
    conn = connect(settings)
    create_schemas(settings, conn)
    row_counts = {}

    # ---- 1. Giao dịch: 13,3 triệu dòng ----
    transactions = settings.raw_table("transactions")
    load_table = settings.raw_table("transactions_load")
    log.info("ingest transactions từ %s", source / "transactions_data.csv")
    copy_csv(
        conn,
        source / "transactions_data.csv",
        load_table,
        [
            "id",
            "date",
            "client_id",
            "card_id",
            "amount",
            "use_chip",
            "merchant_id",
            "merchant_city",
            "merchant_state",
            "zip",
            "mcc",
            "errors",
        ],
    )
    execute(conn, f"DROP TABLE IF EXISTS {transactions}")
    execute(
        conn,
        f"""
        CREATE TABLE {transactions} AS
        SELECT
            id::bigint                   AS txn_id,
            date::timestamp              AS event_ts,
            client_id::bigint            AS client_id,
            card_id::bigint              AS card_id,
            {money_to_number("amount")}  AS amount,
            use_chip                     AS channel,
            merchant_id::bigint          AS merchant_id,
            merchant_city,
            merchant_state,
            mcc::integer                 AS mcc,
            errors
        FROM {load_table}
        ORDER BY event_ts
        """,
    )
    execute(conn, f"DROP TABLE {load_table}")
    # Index theo thời gian: mỗi lần transform chỉ đọc 90 ngày gần nhất nhờ index này
    execute(conn, f"CREATE INDEX ON {transactions} (event_ts)")
    execute(conn, f"ANALYZE {transactions}")
    row_counts["transactions"] = query_value(conn, f"SELECT count(*) FROM {transactions}")

    # ---- 2. Khách hàng ----
    users = settings.raw_table("users")
    load_table = settings.raw_table("users_load")
    copy_csv(
        conn,
        source / "users_data.csv",
        load_table,
        [
            "id",
            "current_age",
            "retirement_age",
            "birth_year",
            "birth_month",
            "gender",
            "address",
            "latitude",
            "longitude",
            "per_capita_income",
            "yearly_income",
            "total_debt",
            "credit_score",
            "num_credit_cards",
        ],
    )
    execute(conn, f"DROP TABLE IF EXISTS {users}")
    execute(
        conn,
        f"""
        CREATE TABLE {users} AS
        SELECT
            id::bigint                              AS client_id,
            current_age::integer                    AS current_age,
            retirement_age::integer                 AS retirement_age,
            birth_year::integer                     AS birth_year,
            birth_month::integer                    AS birth_month,
            gender,
            {money_to_number("per_capita_income")}  AS per_capita_income,
            {money_to_number("yearly_income")}      AS yearly_income,
            {money_to_number("total_debt")}         AS total_debt,
            credit_score::integer                   AS credit_score,
            num_credit_cards::integer               AS num_credit_cards
        FROM {load_table}
        """,
    )
    execute(conn, f"DROP TABLE {load_table}")
    row_counts["users"] = query_value(conn, f"SELECT count(*) FROM {users}")

    # ---- 3. Thẻ (bỏ số thẻ và CVV) ----
    cards = settings.raw_table("cards")
    load_table = settings.raw_table("cards_load")
    copy_csv(
        conn,
        source / "cards_data.csv",
        load_table,
        [
            "id",
            "client_id",
            "card_brand",
            "card_type",
            "card_number",
            "expires",
            "cvv",
            "has_chip",
            "num_cards_issued",
            "credit_limit",
            "acct_open_date",
            "year_pin_last_changed",
            "card_on_dark_web",
        ],
    )
    execute(conn, f"DROP TABLE IF EXISTS {cards}")
    execute(
        conn,
        f"""
        CREATE TABLE {cards} AS
        SELECT
            id::bigint                          AS card_id,
            client_id::bigint                   AS client_id,
            card_brand,
            card_type,
            has_chip = 'YES'                    AS has_chip,
            num_cards_issued::integer           AS num_cards_issued,
            {money_to_number("credit_limit")}   AS credit_limit,
            -- "09/2002" -> 2002-09-01 00:00:00
            to_timestamp('01/' || acct_open_date, 'DD/MM/YYYY')::timestamp AS acct_open_ts,
            to_timestamp('01/' || expires, 'DD/MM/YYYY')::timestamp        AS expires_ts,
            year_pin_last_changed::integer      AS year_pin_last_changed,
            card_on_dark_web = 'Yes'            AS card_on_dark_web
        FROM {load_table}
        """,
    )
    execute(conn, f"DROP TABLE {load_table}")
    row_counts["cards"] = query_value(conn, f"SELECT count(*) FROM {cards}")

    # ---- 4. Mã ngành hàng (MCC): file JSON {"5812": "Eating Places...", ...} ----
    with open(source / "mcc_codes.json", encoding="utf-8") as f:
        mcc_codes = json.load(f)
    mcc_table = settings.raw_table("mcc_codes")
    execute(conn, f"DROP TABLE IF EXISTS {mcc_table}")
    execute(conn, f"CREATE TABLE {mcc_table} (mcc integer, mcc_description text)")
    with conn.cursor() as cursor:
        with cursor.copy(f"COPY {mcc_table} (mcc, mcc_description) FROM STDIN") as copy:
            for code, description in mcc_codes.items():
                copy.write_row((int(code), description))
    row_counts["mcc_codes"] = len(mcc_codes)

    # ---- 5. Nhãn gian lận (chỉ nạp khi được yêu cầu, dành cho mô hình sau này) ----
    if with_labels:
        with open(source / "train_fraud_labels.json", encoding="utf-8") as f:
            labels = json.load(f)["target"]  # {"10649266": "No", ...}
        labels_table = settings.raw_table("fraud_labels")
        execute(conn, f"DROP TABLE IF EXISTS {labels_table}")
        execute(conn, f"CREATE TABLE {labels_table} (txn_id bigint, is_fraud boolean)")
        with conn.cursor() as cursor:
            with cursor.copy(f"COPY {labels_table} (txn_id, is_fraud) FROM STDIN") as copy:
                for transaction_id, label in labels.items():
                    copy.write_row((int(transaction_id), label == "Yes"))
        row_counts["fraud_labels"] = len(labels)

    conn.close()
    return row_counts
