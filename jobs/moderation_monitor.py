"""Run from cron every five minutes; append one JSON status record."""
import asyncio
import fcntl
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
from repositories.database import DATABASE_URL

LOG_FILE = Path(os.getenv('MODERATION_MONITOR_FILE', 'logs/moderation_monitor.log'))
LOCK_FILE = Path(os.getenv('MODERATION_MONITOR_LOCK', 'logs/moderation_monitor.lock'))
logger = logging.getLogger(__name__)


async def collect_metrics() -> dict:
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        row = await conn.fetchrow('''
            SELECT
              (SELECT count(*) FROM moderation_results WHERE status = 'pending') AS pending_count,
              (SELECT EXTRACT(EPOCH FROM (now() - min(created_at)))
                 FROM moderation_results WHERE status = 'pending') AS oldest_pending_seconds,
              (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS outbox_unpublished_count,
              (SELECT EXTRACT(EPOCH FROM (now() - min(created_at)))
                 FROM outbox WHERE published_at IS NULL) AS oldest_outbox_seconds,
              (SELECT count(*) FROM moderation_results
                 WHERE status = 'failed' AND processed_at >= now() - interval '1 hour') AS failed_last_hour
        ''')
        data = dict(row)
        for field in ('oldest_pending_seconds', 'oldest_outbox_seconds'):
            data[field] = float(data[field]) if data[field] is not None else None
        data['alert'] = (data['oldest_pending_seconds'] or 0) > 600
        return data
    finally:
        await conn.close()


def append_log(record: dict) -> None:
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOG_FILE.open('a', encoding='utf-8') as file:
        file.write(json.dumps(record, ensure_ascii=False) + '\n')


async def run_once() -> dict:
    record = {'checked_at': datetime.now(timezone.utc).isoformat(), 'ok': True}
    try:
        record.update(await collect_metrics())
    except Exception as exc:
        logger.warning('Could not query moderation metrics: %s', exc)
        record.update(ok=False, error=str(exc), alert=False)
    append_log(record)
    return record


def main() -> int:
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_FILE.open('a+') as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('Another moderation monitor is running, skipping')
            return 0
        try:
            record = asyncio.run(run_once())
            print(json.dumps(record, ensure_ascii=False))
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
