import json
import logging
from datetime import UTC, datetime
from pathlib import Path

from tracing import trace_id

logger = logging.getLogger(__name__)
AUDIT_PATH = Path("logs/predictions.jsonl")


def write_prediction(item_id: int, result: bool, endpoint: str) -> None:
    record = {
        "trace_id": trace_id.get(),
        "time": datetime.now(UTC).isoformat(),
        "item_id": item_id,
        "is_violation": result,
        "endpoint": endpoint,
    }
    try:
        AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_PATH.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Cannot write prediction audit")
