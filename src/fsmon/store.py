"""
Kho metrics: đọc và ghi 2 bảng trong PostgreSQL.

  - snapshot_runs    : mỗi lần chạy pipeline là 1 dòng (trạng thái, thời gian, lý do...)
  - snapshot_metrics : mỗi con số đo được là 1 dòng (ví dụ null_rate của 1 feature)

Code dùng SQLAlchemy nên chạy được với cả PostgreSQL (khi chạy thật)
và SQLite (khi chạy test, không cần dựng PostgreSQL).
Cấu trúc bảng ở đây phải khớp với file sql/schema.sql.
Mọi thời gian lưu theo múi giờ UTC.
"""

import statistics
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    func,
    insert,
    select,
    update,
)

metadata = MetaData()

# ---------------------------------------------------------------------------
# Bảng 1: snapshot_runs — một dòng cho mỗi lần chạy
# ---------------------------------------------------------------------------
snapshot_runs = Table(
    "snapshot_runs",
    metadata,
    Column("run_id", String(64), primary_key=True),
    Column("snapshot_ts", DateTime(timezone=True), nullable=False, index=True),
    # status: running | audited | published | quarantined | failed_after_gate | failed
    Column("status", String(32), nullable=False),
    Column("health", String(8)),  # pass | warn | fail
    Column("trigger", String(32)),  # ai chạy: manual | airflow | backfill | demo | test
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("gate_decided_at", DateTime(timezone=True)),
    Column("published_at", DateTime(timezone=True)),
    Column("finished_at", DateTime(timezone=True)),
    Column("duration_s", Float),
    Column("row_count", BigInteger),
    Column("git_sha", String(64)),
    Column("feast_version", String(32)),
    Column("reason", Text),
    Column("report_url", Text),
    Column("fault", String(64)),  # lỗi đã tiêm (chỉ có khi chạy demo)
    Column("materialized", Boolean),  # đã đẩy vào online store chưa
    Column("approved_by", String(128)),
    Column("approval_reason", Text),
    Column("approved_at", DateTime(timezone=True)),
    Column("airflow_run_id", String(256)),
)

# ---------------------------------------------------------------------------
# Bảng 2: snapshot_metrics — một dòng cho mỗi con số đo được
# ---------------------------------------------------------------------------
snapshot_metrics = Table(
    "snapshot_metrics",
    metadata,
    Column("id", BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
    Column("run_id", String(64), nullable=False, index=True),
    Column("snapshot_ts", DateTime(timezone=True), nullable=False),
    Column("feature_view", String(128), nullable=False),
    Column("feature", String(128)),  # để trống nếu metric đo cả view (ví dụ row_count)
    Column(
        "check_name", String(64), nullable=False
    ),  # nhóm: schema | volume | freshness | value | drift | online | ops
    Column("metric_name", String(64), nullable=False),
    Column("value", Float),
    Column("warn_threshold", Float),
    Column("fail_threshold", Float),
    Column("status", String(8), nullable=False),  # pass | warn | fail | info
    Column("severity", String(16), nullable=False),  # blocker | advisory | post_publish | info
    Column("baseline_ref", Text),
    Column("detail", Text),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
)
Index(
    "ix_metrics_view_metric_ts",
    snapshot_metrics.c.feature_view,
    snapshot_metrics.c.metric_name,
    snapshot_metrics.c.snapshot_ts,
)


def utcnow() -> datetime:
    """Thời điểm hiện tại theo UTC, bỏ phần micro giây cho gọn."""
    return datetime.now(UTC).replace(microsecond=0)


def as_utc(dt: datetime | None) -> datetime | None:
    """Gắn múi giờ UTC cho một datetime (nếu nó chưa có múi giờ)."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


@dataclass
class Metric:
    """Một con số đo được, sẽ thành một dòng trong bảng snapshot_metrics."""

    feature_view: str  # ví dụ "customer_activity_7d"
    feature: str | None  # ví dụ "amount_mean_7d"; None nếu đo cả view
    check_name: str  # nhóm check, ví dụ "value"
    metric_name: str  # ví dụ "null_rate"
    value: float | None  # giá trị đo được
    status: str  # pass | warn | fail | info
    severity: str  # blocker | advisory | post_publish | info
    warn_threshold: float | None = None
    fail_threshold: float | None = None
    baseline_ref: str | None = None  # so với baseline nào
    detail: str | None = None  # giải thích thêm


def _row_to_dict(row) -> dict:
    """Đổi một dòng kết quả SQL thành dict, và gắn múi giờ UTC cho các cột thời gian."""
    result = dict(row)
    for key, value in result.items():
        if isinstance(value, datetime):
            result[key] = as_utc(value)
    return result


class MetricsStore:
    """Mọi thao tác đọc và ghi kho metrics đều đi qua lớp này."""

    def __init__(self, dsn: str):
        # dsn ví dụ: "postgresql+psycopg://fsmon:fsmon@localhost:5432/fsmon" hoặc "sqlite:///metrics.db"
        if dsn.startswith("postgresql"):
            # Bắt PostgreSQL dùng múi giờ UTC cho kết nối này
            self.engine = create_engine(dsn, pool_pre_ping=True, connect_args={"options": "-c timezone=UTC"})
        else:
            self.engine = create_engine(dsn, pool_pre_ping=True)

    def init_schema(self) -> None:
        """Tạo 2 bảng nếu chưa có (bảng đã có thì giữ nguyên)."""
        metadata.create_all(self.engine)

    # ======================= Bảng snapshot_runs =======================

    def create_run(self, run_id: str, snapshot_ts: datetime, **other_columns) -> None:
        """Thêm một lần chạy mới với trạng thái 'running'."""
        row = {
            "run_id": run_id,
            "snapshot_ts": as_utc(snapshot_ts),
            "status": "running",
            "started_at": utcnow(),
        }
        for column, value in other_columns.items():
            if isinstance(value, datetime):
                value = as_utc(value)
            row[column] = value
        with self.engine.begin() as conn:
            conn.execute(insert(snapshot_runs).values(**row))

    def update_run(self, run_id: str, **columns) -> None:
        """Cập nhật một vài cột của một lần chạy, ví dụ update_run(id, status="published")."""
        values = {}
        for column, value in columns.items():
            if isinstance(value, datetime):
                value = as_utc(value)
            values[column] = value
        query = update(snapshot_runs).where(snapshot_runs.c.run_id == run_id).values(**values)
        with self.engine.begin() as conn:
            conn.execute(query)

    def get_run(self, run_id: str) -> dict | None:
        """Lấy một lần chạy theo run_id."""
        query = select(snapshot_runs).where(snapshot_runs.c.run_id == run_id)
        with self.engine.connect() as conn:
            row = conn.execute(query).mappings().first()
        if row is None:
            return None
        return _row_to_dict(row)

    def runs(self, limit: int = 50) -> list[dict]:
        """Các lần chạy gần nhất, mới nhất trước."""
        query = select(snapshot_runs).order_by(snapshot_runs.c.started_at.desc()).limit(limit)
        with self.engine.connect() as conn:
            rows = conn.execute(query).mappings().all()
        return [_row_to_dict(row) for row in rows]

    def latest_run_for(self, snapshot_ts: datetime, status: str | None = None) -> dict | None:
        """Lần chạy mới nhất của một snapshot (có thể lọc thêm theo trạng thái)."""
        query = select(snapshot_runs).where(snapshot_runs.c.snapshot_ts == as_utc(snapshot_ts))
        if status is not None:
            query = query.where(snapshot_runs.c.status == status)
        query = query.order_by(snapshot_runs.c.started_at.desc()).limit(1)
        with self.engine.connect() as conn:
            row = conn.execute(query).mappings().first()
        if row is None:
            return None
        return _row_to_dict(row)

    def published_runs(self, before: datetime | None = None, limit: int = 7) -> list[dict]:
        """
        Các lần chạy đã publish gần nhất, mới nhất trước. Dùng làm baseline.

        Một snapshot có thể được chạy nhiều lần (chạy lại, duyệt tay...).
        Mỗi snapshot chỉ lấy lần publish mới nhất của nó.
        before: chỉ lấy snapshot cũ hơn mốc này.
        """
        query = select(snapshot_runs).where(snapshot_runs.c.status == "published")
        if before is not None:
            query = query.where(snapshot_runs.c.snapshot_ts < as_utc(before))
        query = query.order_by(snapshot_runs.c.snapshot_ts.desc(), snapshot_runs.c.published_at.desc())
        with self.engine.connect() as conn:
            rows = conn.execute(query).mappings().all()

        result = []
        snapshots_already_taken = set()
        for row in rows:
            run = _row_to_dict(row)
            if run["snapshot_ts"] in snapshots_already_taken:
                continue  # snapshot này đã lấy lần publish mới hơn rồi
            snapshots_already_taken.add(run["snapshot_ts"])
            result.append(run)
            if len(result) >= limit:
                break
        return result

    def serving_snapshot(self, exclude_run: str | None = None) -> datetime | None:
        """
        Snapshot đang được phục vụ ở online store:
        snapshot mới nhất đã publish và đã materialize.
        exclude_run: bỏ qua một lần chạy (dùng khi chính lần chạy đó đang publish).
        """
        query = select(func.max(snapshot_runs.c.snapshot_ts))
        query = query.where(snapshot_runs.c.status == "published")
        query = query.where(snapshot_runs.c.materialized.is_(True))
        if exclude_run is not None:
            query = query.where(snapshot_runs.c.run_id != exclude_run)
        with self.engine.connect() as conn:
            newest = conn.execute(query).scalar()
        return as_utc(newest)

    # ======================= Bảng snapshot_metrics =======================

    def write_metrics(self, run_id: str, snapshot_ts: datetime, metrics: list[Metric]) -> int:
        """Ghi một danh sách Metric vào bảng snapshot_metrics. Trả về số dòng đã ghi."""
        now = utcnow()
        rows = []
        for metric in metrics:
            row = asdict(metric)  # đổi Metric thành dict {feature_view: ..., value: ...}
            row["run_id"] = run_id
            row["snapshot_ts"] = as_utc(snapshot_ts)
            row["recorded_at"] = now
            rows.append(row)
        if rows:
            with self.engine.begin() as conn:
                conn.execute(insert(snapshot_metrics), rows)
        return len(rows)

    def metrics_for_run(self, run_id: str) -> list[dict]:
        """Mọi metric của một lần chạy."""
        query = select(snapshot_metrics).where(snapshot_metrics.c.run_id == run_id)
        with self.engine.connect() as conn:
            rows = conn.execute(query).mappings().all()
        return [dict(row) for row in rows]

    def metric_values(
        self, run_ids: list[str], feature_view: str, metric_name: str, feature: str | None = None
    ) -> list[float]:
        """Giá trị của một metric trong nhiều lần chạy (bỏ giá trị rỗng)."""
        if not run_ids:
            return []
        query = select(snapshot_metrics.c.value)
        query = query.where(snapshot_metrics.c.run_id.in_(run_ids))
        query = query.where(snapshot_metrics.c.feature_view == feature_view)
        query = query.where(snapshot_metrics.c.metric_name == metric_name)
        if feature is None:
            query = query.where(snapshot_metrics.c.feature.is_(None))
        else:
            query = query.where(snapshot_metrics.c.feature == feature)
        with self.engine.connect() as conn:
            rows = conn.execute(query).all()

        values = []
        for (value,) in rows:
            if value is not None:
                values.append(value)
        return values

    def baseline_median(
        self, run_ids: list[str], feature_view: str, metric_name: str, feature: str | None = None
    ) -> float | None:
        """Trung vị của một metric trên các lần chạy baseline. None nếu chưa có dữ liệu."""
        values = self.metric_values(run_ids, feature_view, metric_name, feature)
        if not values:
            return None
        return statistics.median(values)
