"""Publish committed outbox rows to Kafka with at-least-once delivery."""
import asyncio
import json
import logging
import os
from aiokafka import AIOKafkaProducer
import asyncpg
from prometheus_client import start_http_server

from observability.metrics import OUTBOX_OLDEST, OUTBOX_UNPUBLISHED
from observability.tracing import configure_logging, kafka_headers, trace_context

from jobs.kafka import new_producer
from repositories.database import DATABASE_URL
from repositories.outbox import OutboxRepository

logger = logging.getLogger("moderation.relay")
BATCH_SIZE = 100
POLL_INTERVAL = 1.0
RETRY_INTERVAL = 5.0


async def publish_batch(producer: AIOKafkaProducer, limit: int = BATCH_SIZE) -> int:
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        async with conn.transaction():
            outbox = OutboxRepository()
            rows = await outbox.select_unpublished_for_update(conn, limit)
            published_ids = []
            for row in rows:
                # The DB event is stored as jsonb and is returned as JSON text by asyncpg.
                payload = row['payload']
                if isinstance(payload, str):
                    payload = json.loads(payload)
                with trace_context(row["trace_id"]):
                    try:
                        await producer.send_and_wait(
                            row["topic"], key=row["key"], value=payload, headers=kafka_headers(),
                        )
                    except Exception:
                        logger.exception("Could not publish outbox event %s", row["event_id"])
                        raise
                    logger.info("Published moderation task %s to Kafka", payload["task_id"])
                published_ids.append(row['id'])
            await outbox.mark_published(conn, published_ids)
            return len(published_ids)
    finally:
        await conn.close()


async def sample_outbox():
    """Sample the backlog even while the Kafka producer is unavailable."""
    while True:
        try:
            async with asyncio.timeout(3):
                conn = await asyncpg.connect(DATABASE_URL)
                try:
                    row = await conn.fetchrow(
                        """SELECT count(*) AS count,
                                  COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS age
                           FROM outbox WHERE published_at IS NULL"""
                    )
                    OUTBOX_UNPUBLISHED.set(row["count"])
                    OUTBOX_OLDEST.set(max(0, row["age"]))
                finally:
                    await conn.close()
        except Exception:
            logger.warning("Could not sample the outbox backlog", exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


async def main():
    async with asyncio.TaskGroup() as group:
        group.create_task(sample_outbox())
        group.create_task(run_relay())


async def run_relay():
    while True:
        producer = None
        try:
            producer = new_producer()
            await producer.start()
            while True:
                count = await publish_batch(producer)
                if count:
                    logger.info('Published %s outbox events', count)
                else:
                    await asyncio.sleep(POLL_INTERVAL)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception('Outbox relay error; reconnecting')
            await asyncio.sleep(RETRY_INTERVAL)
        finally:
            if producer is not None:
                try:
                    await producer.stop()
                except Exception:
                    logger.exception('Could not stop Kafka producer')


if __name__ == '__main__':
    configure_logging()
    start_http_server(int(os.getenv("RELAY_METRICS_PORT", "8002")))
    asyncio.run(main())
