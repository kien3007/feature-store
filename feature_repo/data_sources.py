"""Nguồn dữ liệu của Feast: bảng published.<view> trong PostgreSQL.

Bảng published chỉ chứa snapshot đã qua cổng chất lượng.
event_timestamp = snapshot_ts, created_timestamp = thời điểm chạy transform.
Tên schema lấy từ biến môi trường FSMON_PUBLISHED_SCHEMA (mặc định "published";
test dùng schema riêng để không đụng dữ liệu thật).
"""

import os

from feast.infra.offline_stores.contrib.postgres_offline_store.postgres_source import PostgreSQLSource

PUBLISHED_SCHEMA = os.environ.get("FSMON_PUBLISHED_SCHEMA", "published")

VIEWS = ["customer_profile", "customer_activity_7d", "customer_activity_30d", "customer_rfm_90d"]


def _source(view: str) -> PostgreSQLSource:
    return PostgreSQLSource(
        name=f"{view}_published",
        table=f"{PUBLISHED_SCHEMA}.{view}",
        timestamp_field="event_timestamp",
        created_timestamp_column="created_timestamp",
        description=f"Snapshot đã publish của {view}",
    )


customer_profile_source = _source("customer_profile")
customer_activity_7d_source = _source("customer_activity_7d")
customer_activity_30d_source = _source("customer_activity_30d")
customer_rfm_90d_source = _source("customer_rfm_90d")
