"""
Ghi cảnh báo vào file data/alerts.log.

Mỗi cảnh báo là một dòng JSON. File này là dấu vết dự phòng:
kể cả khi Grafana tắt, vẫn biết snapshot nào đã bị chặn hay bị cảnh báo.
"""

import json
import logging
from datetime import datetime

from fsmon.store import utcnow

log = logging.getLogger(__name__)


def emit(settings, level: str, event: str, snapshot_ts: datetime, run_id: str, **details) -> dict:
    """
    Ghi một cảnh báo.
      level   : "critical" (snapshot bị chặn, lỗi) hoặc "warning" (cảnh báo nhẹ, duyệt tay)
      event   : tên sự kiện, ví dụ "snapshot_quarantined"
      details : thông tin thêm, ví dụ reason="...", report_url="..."
    """
    record = {
        "at": utcnow().isoformat(),
        "level": level,
        "event": event,
        "snapshot_ts": f"{snapshot_ts:%Y-%m-%d}",
        "run_id": run_id,
    }
    record.update(details)

    settings.alerts_log.parent.mkdir(parents=True, exist_ok=True)
    with open(settings.alerts_log, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    # In ra log của chương trình
    if level == "critical":
        log.error("ALERT %s %s %s", level, event, record.get("reason", ""))
    else:
        log.warning("ALERT %s %s %s", level, event, record.get("reason", ""))
    return record
