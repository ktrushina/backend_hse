"""Best-effort audit log; a failure here must not change the HTTP result."""
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

from observability.tracing import TRACE_ID

logger = logging.getLogger(__name__)
AUDIT_FILE = Path(os.getenv('PREDICTIONS_AUDIT_FILE', 'logs/predictions.jsonl'))


def write_prediction(item_id: int, result: bool, endpoint: str) -> None:
    try:
        AUDIT_FILE.parent.mkdir(parents=True, exist_ok=True)
        record = {
            'time': datetime.now(timezone.utc).isoformat(),
            'item_id': item_id,
            'result': result,
            'endpoint': endpoint,
            'trace_id': TRACE_ID.get(),
        }
        with AUDIT_FILE.open('a', encoding='utf-8') as file:
            file.write(json.dumps(record, ensure_ascii=False) + '\n')
    except Exception:
        logger.exception('Failed to append prediction audit log')
