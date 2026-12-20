"""Isolated checks for homework 4 bonuses; Kafka and database are mocked."""
import asyncio
import signal
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from jobs import moderation_worker, outbox_cleanup
from observability.tracing import TRACE_ID


@asynccontextmanager
async def fake_transaction():
    yield


def test_outbox_cleanup_deletes_both_old_sets():
    conn = SimpleNamespace(
        fetchval=AsyncMock(side_effect=[True, 2, 3, True]),
        transaction=fake_transaction,
        close=AsyncMock(),
    )

    async def run():
        with patch.object(outbox_cleanup.asyncpg, 'connect', new=AsyncMock(return_value=conn)):
            return await outbox_cleanup.cleanup_once()

    result = asyncio.run(run())
    assert result == {'skipped': False, 'outbox_deleted': 2, 'processed_events_deleted': 3}
    queries = [call.args[0] for call in conn.fetchval.await_args_list]
    assert "published_at IS NOT NULL" in queries[1]
    assert "INTERVAL '1 day'" in queries[1]
    assert "INTERVAL '7 days'" in queries[2]
    assert 'pg_advisory_unlock' in queries[3]
    conn.close.assert_awaited_once()


def test_outbox_cleanup_skips_locked_run():
    conn = SimpleNamespace(
        fetchval=AsyncMock(return_value=False),
        transaction=fake_transaction,
        close=AsyncMock(),
    )

    async def run():
        with patch.object(outbox_cleanup.asyncpg, 'connect', new=AsyncMock(return_value=conn)):
            return await outbox_cleanup.cleanup_once()

    assert asyncio.run(run())['skipped'] is True
    conn.fetchval.assert_awaited_once()
    conn.close.assert_awaited_once()


@pytest.mark.parametrize("shutdown_signal", [signal.SIGTERM, signal.SIGINT])
def test_shutdown_finishes_message_then_commits_before_closing(shutdown_signal):
    order = []
    callbacks = {}
    message = SimpleNamespace(
        topic='moderation.requests', partition=0, offset=4,
        headers=[('trace_id', b'worker-trace-test')],
    )
    consumer = SimpleNamespace(
        start=AsyncMock(), stop=AsyncMock(),
        getone=AsyncMock(return_value=message),
        commit=AsyncMock(),
    )
    producer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())

    async def fake_process(*args):
        assert TRACE_ID.get() == 'worker-trace-test'
        order.append('process')
        callbacks[shutdown_signal]()

    async def fake_commit():
        assert TRACE_ID.get() == 'worker-trace-test'
        order.append('commit')

    async def fake_consumer_stop():
        order.append('consumer.stop')

    async def fake_producer_stop():
        order.append('producer.stop')

    consumer.commit.side_effect = fake_commit
    consumer.stop.side_effect = fake_consumer_stop
    producer.stop.side_effect = fake_producer_stop

    async def run():
        loop = asyncio.get_running_loop()
        def save_signal(signum, callback):
            callbacks[signum] = callback
        with patch.object(loop, 'add_signal_handler', side_effect=save_signal), \
             patch.object(loop, 'remove_signal_handler'), \
             patch.object(moderation_worker, 'new_consumer', return_value=consumer), \
             patch.object(moderation_worker, 'new_producer', return_value=producer), \
             patch.object(moderation_worker, 'process_message', side_effect=fake_process):
            status = await moderation_worker.main()
            assert TRACE_ID.get() is None
            return status

    assert asyncio.run(run()) == 0
    assert order == ['process', 'commit', 'consumer.stop', 'producer.stop']
    consumer.getone.assert_awaited_once()
