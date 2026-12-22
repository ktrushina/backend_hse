"""Kafka moderation consumer: deduplication, retry, and dead-letter handling."""
import asyncio
import base64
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

from clients.kafka import DLQ_TOPIC, new_consumer, new_producer
from clients.postgres import DatabaseUnavailable, connection
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from schemas.identifiers import MAX_ID
from schemas.predict import PredictionRequest
from services.predict import PredictionService

import os

from clients.redis import redis_client
from repositories.redis_storage import RedisStorage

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

    def __init__(self, message: str, reference: tuple[int, int, UUID] | None = None):
        super().__init__(message)
        self.reference = reference
        self.attempts = 1


def backoff_delay(attempt: int) -> float:
    """Exponential delay with a cap on its base and bounded random jitter."""
    return min(BASE_DELAY * (2 ** attempt), MAX_DELAY) + random.uniform(0, JITTER)


def decode_message(raw: bytes | None):
    if raw is None:
        raise ValueError("Empty Kafka message")
    return json.loads(raw.decode("utf-8"))


def parse_event(raw: bytes | None) -> dict:
    reference = None
    try:
        event = decode_message(raw)
        if not isinstance(event, dict):
            raise ValueError("Expected JSON object")
        event_id = UUID(event["event_id"])
        for field in ("task_id", "item_id"):
            if type(event[field]) is not int or not 0 <= event[field] <= MAX_ID:
                raise ValueError(f"Invalid {field}")
        reference = event["task_id"], event["item_id"], event_id
        created_at = event.get("created_at")
        if not isinstance(created_at, str) or datetime.fromisoformat(created_at).tzinfo is None:
            raise ValueError("Invalid created_at")
        return event
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise PermanentModerationError(f"Invalid message: {exc}", reference) from exc


def check_pending(task, item_id: int) -> None:
    if task is None or task["item_id"] != item_id:
        raise PermanentModerationError("Moderation task not found or item_id mismatch")
    if task["status"] != "pending":
        raise PermanentModerationError("Task is no longer pending")


async def handle_event(event: dict, service: PredictionService | None = None) -> bool:
    """Read inputs and persist the decision in separate database sessions."""
    service = service or PredictionService()
    event_id = UUID(event["event_id"])
    task_id = event["task_id"]
    item_id = event["item_id"]

    try:
        async with connection() as conn:
            moderation = ModerationRepository(conn)
            if await moderation.was_processed(event_id):
                return False
            check_pending(await moderation.get_job(task_id), item_id)
            row = await ItemRepository(conn).get_prediction_data(item_id)
            if row is None:
                raise PermanentModerationError("Item is missing or closed")
            request = PredictionRequest(**dict(row))
    except (DatabaseUnavailable, OSError, asyncpg.PostgresError, TimeoutError) as exc:
        raise TemporaryModerationError("Could not load moderation task") from exc

    try:
        async with asyncio.timeout(config.MODEL_TIMEOUT_S):
            await inference_delay()
            if random.random() < config.MODEL_FAILURE_RATE:
                raise ModelError("Simulated model failure")
            violation = await asyncio.to_thread(service.predict, request)
    except PermanentModerationError:
        raise
    except Exception as exc:
        raise TemporaryModerationError("Prediction temporarily unavailable") from exc

    try:
        async with connection() as conn, conn.transaction():
            # Lock the ad first, matching /close. Record deduplication and the
            # final decision atomically so competing deliveries cannot write twice.
            item = await ItemRepository(conn).get_for_update(item_id)
            moderation = ModerationRepository(conn)
            if not await moderation.record_processed(event_id):
                return False
            if item is None or item["is_closed"]:
                raise PermanentModerationError("Item is missing or closed")
            check_pending(await moderation.get_job(task_id, lock=True), item_id)
            created_at = await moderation.complete(task_id, violation)
    except (DatabaseUnavailable, OSError, asyncpg.PostgresError, TimeoutError) as exc:
        raise TemporaryModerationError("Could not save moderation result") from exc

    MODERATION_TASK_E2E.observe(
        max(0, (datetime.now(timezone.utc) - created_at).total_seconds())
    )
    await invalidate_result_cache(task_id)
    return True


async def handle_with_retry(event: dict, service: PredictionService | None = None) -> tuple[bool, int]:
    """Return (newly_processed, attempts), retry transient failures only."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return await handle_event(event, service), attempt
        except PermanentModerationError as exc:
            exc.attempts = attempt
            raise
        except TemporaryModerationError:
            if attempt == MAX_ATTEMPTS:
                raise
            logger.warning('Temporary error on attempt %s/%s', attempt, MAX_ATTEMPTS)
            await asyncio.sleep(backoff_delay(attempt - 1))
            MODERATION_RETRIES_TOTAL.inc()
    raise AssertionError('unreachable')



async def mark_failed(
    task_id: int, item_id: int, error: Exception, *, event_id: UUID | None = None,
) -> None:
    async with connection() as conn:
        created_at = await ModerationRepository(conn).fail(
            task_id, item_id, str(error), event_id=event_id,
        )
    if created_at is not None:
        MODERATION_TASK_E2E.observe(
            max(0, (datetime.now(timezone.utc) - created_at).total_seconds())
        )
        await invalidate_result_cache(task_id)


async def send_to_dlq(producer: AIOKafkaProducer, msg, error: Exception, attempts: int) -> None:
    payload = {
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset},
    }
    try:
        payload["original"] = decode_message(msg.value)
    except UnicodeDecodeError:
        payload["original"] = msg.value.decode("utf-8", errors="replace")
        payload["original_base64"] = base64.b64encode(msg.value).decode("ascii")
    except ValueError:
        payload["original"] = msg.value.decode("utf-8") if msg.value is not None else None

    await producer.send_and_wait(
        DLQ_TOPIC, key=msg.key, value=payload, headers=kafka_headers(),
    )
    MODERATION_DLQ_TOTAL.inc()


async def process_message(producer: AIOKafkaProducer, msg,
                          service: PredictionService | None = None) -> bool:
    """Successful return means Kafka offset may safely be committed."""
    try:
        event = parse_event(msg.value)
    except PermanentModerationError as exc:
        logger.warning("Invalid moderation payload: %s", exc)
        # Only update a task when the invalid message can be matched to an
        # outbox event. Unrecognized messages go straight to DLQ.
        if exc.reference is not None:
            task_id, item_id, event_id = exc.reference
            await mark_failed(task_id, item_id, exc, event_id=event_id)
        await send_to_dlq(producer, msg, exc, exc.attempts)
        MODERATION_MESSAGES_TOTAL.labels(status="failed").inc()
        return False

    task_id = event["task_id"]
    item_id = event["item_id"]
    try:
        result, _ = await handle_with_retry(event, service)
    except (PermanentModerationError, TemporaryModerationError) as exc:
        attempts = exc.attempts if isinstance(exc, PermanentModerationError) else MAX_ATTEMPTS
        await mark_failed(task_id, item_id, exc)
        await send_to_dlq(producer, msg, exc, attempts)
        MODERATION_MESSAGES_TOTAL.labels(status="failed").inc()
        logger.warning("Moderation task %s sent to DLQ after %s attempt(s)", task_id, attempts)
        return False

    status = "completed" if result else "duplicate"
    MODERATION_MESSAGES_TOTAL.labels(status=status).inc()
    logger.info("Moderation task %s: %s", task_id, status)
    return result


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
