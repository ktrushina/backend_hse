"""Kafka moderation consumer: deduplication, retry, and dead-letter handling."""
import asyncio
import json
import logging
import random
import signal
from datetime import datetime, timezone
from uuid import UUID
import config
from prometheus_client import start_http_server

from observability.metrics import (
    MODERATION_DLQ_TOTAL, MODERATION_MESSAGES_TOTAL, MODERATION_RETRIES_TOTAL,
    MODERATION_TASK_E2E,
)
from services.model_runner import ModelError
from observability.tracing import configure_logging, kafka_headers, kafka_trace_id, trace_context

import asyncpg
from aiokafka import AIOKafkaProducer

from jobs.kafka import DLQ_TOPIC, new_consumer, new_producer
from repositories.database import DATABASE_URL
from repositories.items import ItemRepository
from schemas.predict import PredictionRequest
from services.predict import PredictionService

import os

from repositories.redis_storage import RedisStorage, redis_client

logger = logging.getLogger("moderation.worker")
MAX_ATTEMPTS = 3
BASE_DELAY = 0.5
MAX_DELAY = 10.0
JITTER = 0.25

async def inference_delay() -> None:
    """Simulate configurable inference latency"""

    delay = random.uniform(
        config.MODEL_DELAY_MIN_S,
        config.MODEL_DELAY_MAX_S,
    )

    await asyncio.sleep(delay)


async def invalidate_result_cache(task_id: int) -> None:
    """Remove a cached result after PostgreSQL data changes."""
    client = redis_client()

    try:
        await RedisStorage(client).delete(task_id)
    except Exception:
        # Redis is an auxiliary storage. A temporary Redis failure
        # must not turn a successfully completed task into a failed one.
        logger.warning(
            "Could not invalidate Redis cache for task %s",
            task_id,
            exc_info=True,
        )
    finally:
        await client.aclose()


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
                # Lock the item first, using the same lock order as /close.
                item = await conn.fetchrow(
                    """
                    SELECT id, is_closed
                    FROM items
                    WHERE id = $1
                    FOR UPDATE
                    """,
                    event['item_id'],
                )

                if item is None:
                    raise PermanentModerationError(
                        'Item not found'
                    )

                if item['is_closed']:
                    raise PermanentModerationError(
                        'Item is closed'
                    )
                task = await conn.fetchrow(
                    'SELECT id, item_id, status, created_at FROM moderation_results WHERE id = $1 FOR UPDATE',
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
                    async with asyncio.timeout(config.MODEL_TIMEOUT_S):
                        await inference_delay()
                        if random.random() < config.MODEL_FAILURE_RATE:
                            raise ModelError("Simulated model failure")
                        violation = await asyncio.to_thread(service.predict, request)
                except PermanentModerationError:
                    raise
                except Exception as exc:
                    raise TemporaryModerationError(
                        'Prediction temporarily unavailable'
                    ) from exc


                await conn.execute(
                    '''UPDATE moderation_results
                       SET status = 'completed', is_violation = $2,
                           error_message = NULL, processed_at = now()
                       WHERE id = $1''',
                    event['task_id'], violation,
                )
            MODERATION_TASK_E2E.observe(
                max(0, (datetime.now(timezone.utc) - task["created_at"]).total_seconds())
            )
            await invalidate_result_cache(event['task_id'])
            return True
        except asyncpg.PostgresError as exc:
            raise TemporaryModerationError(
                'Database operation failed'
            ) from exc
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
            MODERATION_RETRIES_TOTAL.inc()
    raise AssertionError('unreachable')



async def mark_failed(task_id: int | None, error: Exception) -> None:
    if task_id is None:
        return

    conn = await asyncpg.connect(DATABASE_URL)

    try:
        updated = await conn.fetchval(
            """UPDATE moderation_results
               SET status = 'failed',
                   is_violation = NULL,
                   error_message = $2,
                   processed_at = now()
               WHERE id = $1 AND status = 'pending'
               RETURNING created_at""",
            task_id,
            str(error)[:2000],
        )
    finally:
        await conn.close()

    if updated is not None:
        MODERATION_TASK_E2E.observe(
            max(0, (datetime.now(timezone.utc) - updated).total_seconds())
        )
        await invalidate_result_cache(task_id)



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
        headers=kafka_headers(),
    )
    MODERATION_DLQ_TOTAL.inc()


async def process_message(producer: AIOKafkaProducer, msg,
                          service: PredictionService | None = None) -> bool:
    """Successful return means Kafka offset may safely be committed."""
    task_id = None
    attempts = 1
    try:
        event = parse_event(msg.value)
        task_id = event['task_id']
        result, attempts = await handle_with_retry(event, service)
        status = "completed" if result else "duplicate"
        MODERATION_MESSAGES_TOTAL.labels(status=status).inc()
        logger.info("Moderation task %s: %s", task_id, status)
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
        MODERATION_MESSAGES_TOTAL.labels(status="failed").inc()
        return False
    except TemporaryModerationError as exc:
        await mark_failed(task_id, exc)
        await send_to_dlq(producer, msg, exc, MAX_ATTEMPTS)
        MODERATION_MESSAGES_TOTAL.labels(status="failed").inc()
        return False


async def main() -> int:
    """Finish the in-flight message on SIGINT/SIGTERM before exiting normally.

    We do not cancel process_message on a shutdown request. Polling with a timeout
    allows an idle worker to notice a signal without needing a new Kafka message.
    """
    stop_requested = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed_signals = []
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signum, stop_requested.set)
            installed_signals.append(signum)
        except (NotImplementedError, RuntimeError):
            logger.warning('Signal handler unavailable for %s', signum)

    try:
        while not stop_requested.is_set():
            consumer = new_consumer()
            producer = new_producer()
            try:
                await producer.start()
                await consumer.start()
                logger.info('Moderation worker started (group=moderation-worker)')

                while not stop_requested.is_set():
                    # No new work is started after a shutdown request. If a signal
                    # arrives during processing, we still finish and commit.
                    try:
                        msg = await asyncio.wait_for(consumer.getone(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    with trace_context(kafka_trace_id(getattr(msg, "headers", ()))):
                        try:
                            await process_message(producer, msg)
                            await consumer.commit()
                        except Exception:
                            logger.exception("Could not process or commit Kafka message")
                            raise
                        logger.info('Committed %s[%s] offset %s',
                                    msg.topic, msg.partition, msg.offset)
                logger.info('Shutdown requested; current message finished')
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception('Worker failed; uncommitted message can be retried')
                if stop_requested.is_set():
                    # Do not silently report successful graceful processing when
                    # the in-flight task/commit was actually unsuccessful.
                    return 1
                try:
                    await asyncio.wait_for(stop_requested.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
            finally:
                try:
                    await consumer.stop()
                finally:
                    await producer.stop()
        return 0
    finally:
        for signum in installed_signals:
            loop.remove_signal_handler(signum)


if __name__ == '__main__':
    configure_logging()
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    raise SystemExit(asyncio.run(main()))
