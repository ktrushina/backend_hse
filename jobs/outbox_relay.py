"""Publish committed outbox rows to Kafka with at-least-once delivery."""
import asyncio
import json
import logging
from aiokafka import AIOKafkaProducer
import asyncpg

from jobs.kafka import new_producer
from repositories.database import DATABASE_URL
from repositories.outbox import OutboxRepository

logger = logging.getLogger(__name__)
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
                await producer.send_and_wait(row['topic'], key=row['key'], value=payload)
                published_ids.append(row['id'])
            await outbox.mark_published(conn, published_ids)
            return len(published_ids)
    finally:
        await conn.close()


async def main():
    logging.basicConfig(level=logging.INFO)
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
    asyncio.run(main())
