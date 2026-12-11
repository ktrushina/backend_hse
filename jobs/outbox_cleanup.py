"""Remove old published events under a session-level PostgreSQL advisory lock.

Usage: python -m jobs.outbox_cleanup
"""
import asyncio
import json
import logging
import os
from datetime import datetime, timezone

import asyncpg

from repositories.database import DATABASE_URL

logger = logging.getLogger(__name__)
LOCK_ID = int(os.getenv('OUTBOX_CLEANUP_LOCK_ID', '5000001'))


async def cleanup_once() -> dict:
    """Return deleted row counts; skip immediately when another cleanup owns the lock."""
    conn = await asyncpg.connect(DATABASE_URL)
    locked = False
    try:
        locked = await conn.fetchval('SELECT pg_try_advisory_lock($1::BIGINT)', LOCK_ID)
        if not locked:
            logger.info('Outbox cleanup is running elsewhere; skipping')
            return {'skipped': True, 'outbox_deleted': 0, 'processed_events_deleted': 0}

        async with conn.transaction():
            # Keep unpublished events indefinitely: relay may still need them.
            outbox_deleted = await conn.fetchval('''
                WITH deleted AS (
                    DELETE FROM outbox
                    WHERE published_at IS NOT NULL
                      AND published_at < now() - INTERVAL '1 day'
                    RETURNING 1
                ) SELECT count(*) FROM deleted
            ''')
            processed_deleted = await conn.fetchval('''
                WITH deleted AS (
                    DELETE FROM processed_events
                    WHERE processed_at < now() - INTERVAL '7 days'
                    RETURNING 1
                ) SELECT count(*) FROM deleted
            ''')
        return {
            'skipped': False,
            'outbox_deleted': int(outbox_deleted),
            'processed_events_deleted': int(processed_deleted),
        }
    finally:
        try:
            if locked:
                await conn.fetchval('SELECT pg_advisory_unlock($1::BIGINT)', LOCK_ID)
        finally:
            await conn.close()


async def main() -> int:
    try:
        result = await cleanup_once()
    except Exception:
        logger.exception('Outbox cleanup failed')
        return 1
    print(json.dumps({'at': datetime.now(timezone.utc).isoformat(), **result}))
    return 0


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    raise SystemExit(asyncio.run(main()))
