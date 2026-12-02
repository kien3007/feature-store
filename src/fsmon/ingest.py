"""
Bước INGEST: đổi dữ liệu gốc (CSV, JSON trong thư mục dataset/) sang Parquet trong data/raw/.

Chỉ cần chạy một lần (hoặc khi có dữ liệu gốc mới). Các bước sau chỉ đọc data/raw/.
Trong lúc chuyển đổi:
  - cột tiền dạng "$1,234.50" được đổi thành số 1234.5
  - ngày dạng "09/2002" được đổi thành thời điểm 2002-09-01
  - cột nhạy cảm (số thẻ, mã CVV) bị bỏ, không bao giờ vào data/raw/
"""

import json
import logging

import pyarrow as pa
import pyarrow.parquet as pq

from fsmon.db import connect, sql_path

log = logging.getLogger(__name__)


def money_to_number(column: str) -> str:
    """SQL đổi cột tiền dạng chữ ("$1,234.50") thành số (1234.5): bỏ ký tự $ và dấu phẩy."""
    return f"CAST(REPLACE(REPLACE({column}, '$', ''), ',', '') AS DOUBLE)"


def count_rows(con, parquet_file) -> int:
    return con.execute(f"SELECT count(*) FROM {sql_path(parquet_file)}").fetchone()[0]


def ingest(settings, with_labels: bool = False) -> dict:
    """Chuyển cả 4 nguồn (giao dịch, khách hàng, thẻ, mã ngành hàng) sang Parquet. Trả về số dòng mỗi bảng."""
    source = settings.source_dir
    raw = settings.raw_dir
    raw.mkdir(parents=True, exist_ok=True)
    con = connect(settings)
    row_counts = {}

    # ---- 1. Giao dịch: 13,3 triệu dòng, sắp theo thời gian ----
    transactions_csv = source / "transactions_data.csv"
    transactions_parquet = raw / "transactions.parquet"
    log.info("ingest transactions từ %s", transactions_csv)
    con.execute(
        f"""
        COPY (
            SELECT
                CAST(id AS BIGINT)            AS txn_id,
                CAST(date AS TIMESTAMP)       AS event_ts,
                CAST(client_id AS BIGINT)     AS client_id,
                CAST(card_id AS BIGINT)       AS card_id,
                {money_to_number("amount")}   AS amount,
                use_chip                      AS channel,
                CAST(merchant_id AS BIGINT)   AS merchant_id,
                merchant_city,
                merchant_state,
                CAST(mcc AS INTEGER)          AS mcc,
                errors
            FROM read_csv(
                {sql_path(transactions_csv)},
                header = true,
                quote = '"',
                escape = '"',
                types = {{'errors': 'VARCHAR', 'merchant_state': 'VARCHAR', 'zip': 'VARCHAR'}}
            )
            ORDER BY event_ts
        )
        TO {sql_path(transactions_parquet)} (FORMAT parquet, ROW_GROUP_SIZE 250000, COMPRESSION zstd)
        """
    )
    row_counts["transactions"] = count_rows(con, transactions_parquet)

    # ---- 2. Khách hàng ----
    users_csv = source / "users_data.csv"
    users_parquet = raw / "users.parquet"
    con.execute(
        f"""
        COPY (
            SELECT
                CAST(id AS BIGINT)                  AS client_id,
                CAST(current_age AS INTEGER)        AS current_age,
                CAST(retirement_age AS INTEGER)     AS retirement_age,
                CAST(birth_year AS INTEGER)         AS birth_year,
                CAST(birth_month AS INTEGER)        AS birth_month,
                gender,
                {money_to_number("per_capita_income")} AS per_capita_income,
                {money_to_number("yearly_income")}     AS yearly_income,
                {money_to_number("total_debt")}        AS total_debt,
                CAST(credit_score AS INTEGER)       AS credit_score,
                CAST(num_credit_cards AS INTEGER)   AS num_credit_cards
            FROM read_csv({sql_path(users_csv)}, header = true, all_varchar = true)
        )
        TO {sql_path(users_parquet)} (FORMAT parquet)
        """
    )
    row_counts["users"] = count_rows(con, users_parquet)

    # ---- 3. Thẻ (bỏ số thẻ và CVV) ----
    cards_csv = source / "cards_data.csv"
    cards_parquet = raw / "cards.parquet"
    con.execute(
        f"""
        COPY (
            SELECT
                CAST(id AS BIGINT)                  AS card_id,
                CAST(client_id AS BIGINT)           AS client_id,
                card_brand,
                card_type,
                has_chip = 'YES'                    AS has_chip,
                CAST(num_cards_issued AS INTEGER)   AS num_cards_issued,
                {money_to_number("credit_limit")}   AS credit_limit,
                -- "09/2002" -> ngày 01/09/2002
                strptime('01/' || acct_open_date, '%d/%m/%Y') AS acct_open_ts,
                strptime('01/' || expires, '%d/%m/%Y')        AS expires_ts,
                CAST(year_pin_last_changed AS INTEGER) AS year_pin_last_changed,
                card_on_dark_web = 'Yes'            AS card_on_dark_web
            FROM read_csv({sql_path(cards_csv)}, header = true, all_varchar = true)
        )
        TO {sql_path(cards_parquet)} (FORMAT parquet)
        """
    )
    row_counts["cards"] = count_rows(con, cards_parquet)
    con.close()

    # ---- 4. Mã ngành hàng (MCC): file JSON {"5812": "Eating Places...", ...} ----
    with open(source / "mcc_codes.json", encoding="utf-8") as f:
        mcc_codes = json.load(f)
    codes = []
    descriptions = []
    for code, description in mcc_codes.items():
        codes.append(int(code))
        descriptions.append(description)
    pq.write_table(pa.table({"mcc": codes, "mcc_description": descriptions}), raw / "mcc_codes.parquet")
    row_counts["mcc_codes"] = len(mcc_codes)

    # ---- 5. Nhãn gian lận (chỉ nạp khi được yêu cầu, dành cho mô hình sau này) ----
    if with_labels:
        with open(source / "train_fraud_labels.json", encoding="utf-8") as f:
            labels = json.load(f)["target"]  # {"10649266": "No", ...}
        transaction_ids = []
        is_fraud = []
        for transaction_id, label in labels.items():
            transaction_ids.append(int(transaction_id))
            is_fraud.append(label == "Yes")
        table = pa.table({"txn_id": pa.array(transaction_ids, pa.int64()), "is_fraud": pa.array(is_fraud)})
        pq.write_table(table, raw / "fraud_labels.parquet")
        row_counts["fraud_labels"] = len(labels)

    return row_counts
