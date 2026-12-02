"""Transform không dùng dữ liệu tương lai, publish idempotent, hợp đồng khớp Feast."""

import importlib
import sys
from datetime import timedelta

import pandas as pd

from fsmon.db import connect, execute, query_value
from fsmon.publish import merge_into_published
from fsmon.transform import transform
from tests.conftest import DATA_END, REPO


def read_table(settings, table: str) -> pd.DataFrame:
    """Đọc một bảng thành DataFrame (bỏ cột created_timestamp vì nó đổi mỗi lần chạy), sắp theo client_id."""
    conn = connect(settings)
    cursor = conn.execute(f"SELECT * FROM {table}")
    frame = pd.DataFrame(cursor.fetchall(), columns=[column.name for column in cursor.description])
    conn.close()
    frame = frame.drop(columns=["created_timestamp"])
    return frame.sort_values("client_id").reset_index(drop=True)


def test_transform_is_deterministic(env):
    settings, _ = env
    transform(settings, DATA_END)
    first = {view: read_table(settings, settings.staging_table(view, DATA_END)) for view in settings.views}
    transform(settings, DATA_END)
    for view in settings.views:
        second = read_table(settings, settings.staging_table(view, DATA_END))
        assert first[view].equals(second), view


def test_transform_uses_no_future_data(env):
    settings, _ = env
    ts = DATA_END - timedelta(days=20)
    transform(settings, ts)
    table = settings.staging_table("customer_activity_7d", ts)
    before = read_table(settings, table)

    # Thêm giao dịch khổng lồ đúng tại và sau snapshot_ts: feature không được đổi.
    conn = connect(settings)
    execute(
        conn,
        f"""
        INSERT INTO {settings.raw_table("transactions")}
        SELECT txn_id + 10000000, TIMESTAMP '{ts:%Y-%m-%d} 00:00:00' + make_interval(hours => h),
               client_id, card_id, 1e6, channel, merchant_id, merchant_city, merchant_state, mcc, errors
        FROM {settings.raw_table("transactions")}, generate_series(0, 2) AS h
        WHERE txn_id < 50
        """,
    )
    conn.close()
    transform(settings, ts)
    after = read_table(settings, table)
    assert before.equals(after)
    assert after["amount_max_7d"].max() < 1e6


def test_publish_twice_same_snapshot_no_duplicates(env):
    settings, _ = env
    for ts in (DATA_END - timedelta(days=1), DATA_END):
        transform(settings, ts)
        merge_into_published(settings, ts)

    def published_counts():
        conn = connect(settings)
        counts = {
            view: query_value(conn, f"SELECT count(*) FROM {settings.published_table(view)}") for view in settings.views
        }
        conn.close()
        return counts

    counts_before = published_counts()
    # chạy lại đúng mốc cuối
    transform(settings, DATA_END)
    merge_into_published(settings, DATA_END)
    assert published_counts() == counts_before

    conn = connect(settings)
    for view in settings.views:
        duplicates = query_value(
            conn,
            f"SELECT count(*) - count(DISTINCT (client_id, event_timestamp)) FROM {settings.published_table(view)}",
        )
        assert duplicates == 0
    conn.close()


def test_feast_schema_matches_contract(env):
    settings, _ = env
    sys.path.insert(0, str(REPO / "feature_repo"))
    try:
        fv = importlib.import_module("feature_views")
    finally:
        sys.path.pop(0)
    from feast.types import Float64, Int64, String

    mapping = {Int64: "int64", Float64: "double", String: "string"}
    for view, spec in settings.views.items():
        obj = getattr(fv, view)
        feast_schema = {f.name: mapping[f.dtype] for f in obj.schema if f.name != "client_id"}
        contract = {k: v["type"] for k, v in spec["features"].items()}
        assert feast_schema == contract, view
        assert obj.tags["contract_version"] == str(spec["contract_version"])
        assert obj.ttl == timedelta(days=spec["ttl_days"])


def test_replay_clock(env):
    settings, _ = env
    assert f"{settings.snapshot_from_logical('2026-11-27'):%Y-%m-%d}" == "2019-10-01"
    assert f"{settings.snapshot_from_logical('2026-10-28'):%Y-%m-%d}" == "2019-09-01"
