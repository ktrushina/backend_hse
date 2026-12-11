"""Kafka moderation consumer: deduplication, retry, and dead-letter handling."""
import asyncio
import json
import logging
import random
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaProducer

from jobs.kafka import DLQ_TOPIC, new_consumer, new_producer
from repositories.database import DATABASE_URL
from repositories.items import ItemRepository
from schemas.predict import PredictionRequest
from services.predict import PredictionService

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
BASE_DELAY = 0.5
MAX_DELAY = 10.0
JITTER = 0.25


class TemporaryModerationError(Exception):
    """Transient database, network, or model failure."""


class PermanentModerationError(Exception):
    """Malformed task, removed item, or nonrecoverable model failure."""


def backoff_delay(attempt: int) -> float:
    """Exponential delay with a cap on its base and bounded random jitter."""
    return min(BASE_DELAY * (2 ** attempt), MAX_DELAY) + random.uniform(0, JITTER)


def parse_event(raw: bytes) -> dict:
    try:
        event = json.loads(raw.decode('utf-8'))
        if not isinstance(event, dict):
            raise ValueError('Expected JSON object')
        UUID(event['event_id'])
        for field in ('task_id', 'item_id'):
            if type(event[field]) is not int or event[field] < 0:
                raise ValueError(f'Invalid {field}')
        if not isinstance(event.get('created_at'), str):
            raise ValueError('Invalid created_at')
        return event
    except (ValueError, KeyError, TypeError, UnicodeDecodeError, AttributeError) as exc:
        raise PermanentModerationError(f'Invalid message: {exc}') from exc


async def handle_event(event: dict, service: PredictionService | None = None) -> bool:
    """Run inference once for each event_id, atomically with DB completion."""
    service = service or PredictionService()
    try:
        conn = await asyncpg.connect(DATABASE_URL)
    except (OSError, asyncpg.PostgresError, asyncio.TimeoutError) as exc:
        raise TemporaryModerationError('Database unavailable') from exc
    try:
        try:
            async with conn.transaction():
                task = await conn.fetchrow(
                    'SELECT id, item_id, status FROM moderation_results WHERE id = $1 FOR UPDATE',
                    event['task_id'],
                )
                if task is None or task['item_id'] != event['item_id']:
                    raise PermanentModerationError('Moderation task not found or item_id mismatch')

                # If two consumers race on the same event, the UNIQUE key serializes them.
                inserted = await conn.fetchval(
                    '''INSERT INTO processed_events(event_id) VALUES ($1)
                       ON CONFLICT DO NOTHING RETURNING event_id''',
                    UUID(event['event_id']),
                )
                if inserted is None:
                    logger.info('Duplicate event %s ignored', event['event_id'])
                    return False
                if task['status'] != 'pending':
                    raise PermanentModerationError('Task is no longer pending')

                row = await ItemRepository(conn).get_prediction_data(event['item_id'])
                if row is None:
                    raise PermanentModerationError('Item was removed before moderation')
                request = PredictionRequest(**dict(row))
                try:
                    violation = service.predict(request)
                except PermanentModerationError:
                    raise
                except Exception as exc:
                    raise TemporaryModerationError('Prediction temporarily unavailable') from exc

                await conn.execute(
                    '''UPDATE moderation_results
                       SET status = 'completed', is_violation = $2,
                           error_message = NULL, processed_at = now()
                       WHERE id = $1''',
                    event['task_id'], violation,
                )
                return True
        except asyncpg.PostgresError as exc:
            raise TemporaryModerationError('Database operation failed') from exc
    finally:
        await conn.close()


async def handle_with_retry(event: dict, service: PredictionService | None = None) -> tuple[bool, int]:
    """Return (newly_processed, attempts), retry transient failures only."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return await handle_event(event, service), attempt
        except TemporaryModerationError:
            if attempt == MAX_ATTEMPTS:
                raise
            logger.warning('Temporary error on attempt %s/%s', attempt, MAX_ATTEMPTS)
            await asyncio.sleep(backoff_delay(attempt - 1))
    raise AssertionError('unreachable')


async def mark_failed(task_id: int | None, error: Exception) -> None:
    if task_id is None:
        return
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await conn.execute(
            '''UPDATE moderation_results SET status = 'failed',
                      is_violation = NULL, error_message = $2, processed_at = now()
               WHERE id = $1 AND status = 'pending' ''',
            task_id, str(error)[:2000],
        )
    finally:
        await conn.close()


async def send_to_dlq(producer: AIOKafkaProducer, msg, error: Exception, attempts: int) -> None:
    try:
        original = json.loads(msg.value.decode('utf-8'))
    except (UnicodeDecodeError, ValueError):
        original = msg.value.decode('utf-8', errors='replace')
    key = msg.key.decode('utf-8', errors='replace') if msg.key else ''
    await producer.send_and_wait(
        DLQ_TOPIC, key=key,
        value={
            'original': original,
            'error_type': type(error).__name__,
            'error': str(error),
            'attempts': attempts,
            'failed_at': datetime.now(timezone.utc).isoformat(),
            'source': {'topic': msg.topic, 'partition': msg.partition, 'offset': msg.offset},
        },
    )


async def process_message(producer: AIOKafkaProducer, msg,
                          service: PredictionService | None = None) -> bool:
    """Successful return means Kafka offset may safely be committed."""
    task_id = None
    attempts = 1
    try:
        event = parse_event(msg.value)
        task_id = event['task_id']
        result, attempts = await handle_with_retry(event, service)
        return result
    except PermanentModerationError as exc:
        logger.warning('Permanent moderation error: %s', exc)
        # For a malformed but JSON-decodable message, use its task_id if valid.
        if task_id is None:
            try:
                obj = json.loads(msg.value)
                if isinstance(obj, dict) and type(obj.get('task_id')) is int:
                    task_id = obj['task_id']
            except (TypeError, ValueError):
                pass
        await mark_failed(task_id, exc)
        await send_to_dlq(producer, msg, exc, attempts)
        return False
    except TemporaryModerationError as exc:
        await mark_failed(task_id, exc)
        await send_to_dlq(producer, msg, exc, MAX_ATTEMPTS)
        return False


async def main():
    logging.basicConfig(level=logging.INFO)
    while True:
        consumer = new_consumer()
        producer = new_producer()
        try:
            await producer.start()
            await consumer.start()
            async for msg in consumer:
                await process_message(producer, msg)
                await consumer.commit()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception('Worker failed, reconnecting without acknowledging failed message')
            await asyncio.sleep(5)
        finally:
            await consumer.stop()
            await producer.stop()


if __name__ == '__main__':
    asyncio.run(main())
