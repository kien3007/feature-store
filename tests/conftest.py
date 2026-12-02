"""
Fixture cho test.

Mỗi test chạy trong một bộ schema PostgreSQL riêng, có tiền tố ngẫu nhiên
(ví dụ t1a2b3c4d_raw, t1a2b3c4d_staging, ...), nạp sẵn dữ liệu giao dịch tổng hợp nhỏ
(60 khách hàng, 150 ngày). Test xong thì xóa cả bộ schema.
Kho metrics dùng SQLite trong thư mục tạm.

Cần PostgreSQL đang chạy (make up). Địa chỉ lấy từ biến môi trường FSMON_DATA_DSN,
mặc định postgresql://fsmon:fsmon@localhost:5432/fsmon.
"""

import shutil
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import psycopg
import pytest

from fsmon.config import load_settings
from fsmon.db import connect, create_schemas, execute
from fsmon.publish import merge_into_published
from fsmon.runner import step_audit, step_transform
from fsmon.store import MetricsStore, utcnow

REPO = Path(__file__).resolve().parents[1]
N_CLIENTS = 60
DATA_END = datetime(2020, 1, 31)
DATA_START = DATA_END - timedelta(days=150)


def make_raw(settings, seed: int = 7) -> None:
    """Tạo dữ liệu tổng hợp trong schema raw của test: transactions, users, cards."""
    rng = np.random.default_rng(seed)
    conn = connect(settings)
    create_schemas(settings, conn)

    # ---- Giao dịch: khoảng 2 giao dịch mỗi khách mỗi ngày ----
    transactions = settings.raw_table("transactions")
    execute(
        conn,
        f"""
        CREATE TABLE {transactions} (
            txn_id bigint, event_ts timestamp, client_id bigint, card_id bigint, amount double precision,
            channel text, merchant_id bigint, merchant_city text, merchant_state text, mcc integer, errors text
        )
        """,
    )
    total_minutes = int((DATA_END - DATA_START).total_seconds() // 60)
    count = N_CLIENTS * 150 * 2
    minute_offsets = np.sort(rng.integers(0, total_minutes, count))
    clients = rng.integers(0, N_CLIENTS, count)
    amounts = np.round(rng.lognormal(3.5, 1.0, count) * np.where(rng.random(count) < 0.05, -1, 1), 2)
    channels = rng.choice(["Swipe Transaction", "Chip Transaction", "Online Transaction"], count, p=[0.5, 0.4, 0.1])
    mccs = rng.choice([5411, 5812, 5541, 4829, 5311, 5912, 5300, 4121, 5814, 7538, 5499, 4784], count)
    has_error = rng.random(count) < 0.02
    with conn.cursor() as cursor:
        with cursor.copy(f"COPY {transactions} FROM STDIN") as copy:
            for i in range(count):
                channel = str(channels[i])
                copy.write_row(
                    (
                        i + 1,
                        DATA_START + timedelta(minutes=int(minute_offsets[i])),
                        int(clients[i]),
                        int(clients[i]) * 10,
                        float(amounts[i]),
                        channel,
                        int(rng.integers(1, 200)),
                        "ONLINE" if channel == "Online Transaction" else "Town",
                        "CA",
                        int(mccs[i]),
                        "Bad PIN" if has_error[i] else None,
                    )
                )

    # ---- Khách hàng ----
    users = settings.raw_table("users")
    execute(
        conn,
        f"""
        CREATE TABLE {users} (
            client_id bigint, current_age integer, retirement_age integer, birth_year integer,
            birth_month integer, gender text, per_capita_income double precision, yearly_income double precision,
            total_debt double precision, credit_score integer, num_credit_cards integer
        )
        """,
    )
    ages = rng.integers(20, 80, N_CLIENTS)
    genders = rng.choice(["Male", "Female"], N_CLIENTS)
    per_capita = rng.uniform(1e4, 5e4, N_CLIENTS)
    incomes = rng.uniform(2e4, 1e5, N_CLIENTS)
    debts = rng.uniform(0, 1e5, N_CLIENTS)
    scores = rng.integers(500, 850, N_CLIENTS)
    card_counts = rng.integers(1, 5, N_CLIENTS)
    with conn.cursor() as cursor:
        with cursor.copy(f"COPY {users} FROM STDIN") as copy:
            for client in range(N_CLIENTS):
                copy.write_row(
                    (
                        client,
                        int(ages[client]),
                        67,
                        1970,
                        1,
                        str(genders[client]),
                        float(per_capita[client]),
                        float(incomes[client]),
                        float(debts[client]),
                        int(scores[client]),
                        int(card_counts[client]),
                    )
                )

    # ---- Thẻ: khách thứ c có 1 + (c % 3) thẻ ----
    cards = settings.raw_table("cards")
    execute(
        conn,
        f"""
        CREATE TABLE {cards} (
            card_id bigint, client_id bigint, card_brand text, card_type text, has_chip boolean,
            num_cards_issued integer, credit_limit double precision, acct_open_ts timestamp,
            expires_ts timestamp, year_pin_last_changed integer, card_on_dark_web boolean
        )
        """,
    )
    owners = []
    for client in range(N_CLIENTS):
        for _ in range(1 + client % 3):
            owners.append(client)
    limits = rng.uniform(1e3, 3e4, len(owners))
    with conn.cursor() as cursor:
        with cursor.copy(f"COPY {cards} FROM STDIN") as copy:
            for k, client in enumerate(owners):
                copy.write_row(
                    (
                        client * 10 + k,
                        client,
                        "Visa",
                        "Debit",
                        True,
                        1,
                        float(limits[k]),
                        datetime(2010 + k % 9, 1, 1),
                        datetime(2025, 1, 1),
                        2015,
                        False,
                    )
                )
    execute(conn, f"CREATE INDEX ON {transactions} (event_ts)")
    conn.close()


def drop_test_schemas(settings) -> None:
    conn = connect(settings)
    for schema in (settings.raw_schema, settings.staging_schema, settings.published_schema, settings.quarantine_schema):
        execute(conn, f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    conn.close()


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Repo tạm + bộ schema PostgreSQL riêng có dữ liệu tổng hợp + kho metrics SQLite."""
    shutil.copytree(REPO / "config", tmp_path / "config")
    shutil.copytree(
        REPO / "feature_repo", tmp_path / "feature_repo", ignore=shutil.ignore_patterns("__pycache__", "*.pyc")
    )
    (tmp_path / "data").mkdir()

    prefix = f"t{uuid.uuid4().hex[:8]}_"
    monkeypatch.setenv("FSMON_SCHEMA_PREFIX", prefix)
    settings = load_settings(tmp_path)
    settings.pipeline["verify"]["sample_size"] = 40
    settings.pipeline["verify"]["latency_samples"] = 5

    try:
        make_raw(settings)
    except psycopg.OperationalError as error:
        pytest.fail(f"không kết nối được PostgreSQL ({settings.data_dsn}); chạy `make up` trước: {error}")

    store = MetricsStore(f"sqlite:///{(tmp_path / 'metrics.db').as_posix()}")
    store.init_schema()
    yield settings, store
    drop_test_schemas(settings)


def fast_publish(settings, store, ts: datetime) -> str:
    """Publish không qua Feast (cho test check): transform, audit, chép vào bảng published."""
    run_id = step_transform(settings, store, ts, trigger="test")
    step_audit(settings, store, ts)
    merge_into_published(settings, ts)
    store.update_run(run_id, status="published", published_at=utcnow(), materialized=False)
    return run_id


@pytest.fixture
def warm_env(env):
    """env với 7 snapshot đã publish, đủ baseline cho check tương đối."""
    settings, store = env
    first = DATA_END - timedelta(days=10)
    for i in range(settings.baseline_min):
        fast_publish(settings, store, first + timedelta(days=i))
    return settings, store, first + timedelta(days=settings.baseline_min)
