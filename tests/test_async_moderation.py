"""Homework 4: HTTP, SQL atomicity, relay, deduplication and DLQ tests.

Requires the same PostgreSQL fixture as homework 3; Kafka is mocked.
"""
import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID, uuid4

import asyncpg
import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
import config

from main import app
from config import DATABASE_URL
from jobs import audit, moderation_worker as worker, outbox_relay
from repositories.moderation import ModerationRepository

client = TestClient(app)
real_inference_delay = worker.inference_delay
@pytest.fixture(autouse=True)
def mock_worker_inference_delay(monkeypatch):
    """Disable artificial inference delay in tests."""

    async def no_delay():
        return None

    monkeypatch.setattr(worker, "inference_delay", no_delay)



@pytest.fixture
def moderation_records(db_records):
    """Clean up every moderation event before db_records removes the item."""
    item_id = db_records['item_id']
    yield db_records

    async def cleanup():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            # Include event IDs in processed_events to make repeat runs independent.
            event_ids = await conn.fetch(
                '''SELECT event_id FROM outbox
                   WHERE (payload->>'item_id')::INTEGER = $1''', item_id,
            )
            if event_ids:
                await conn.execute(
                    'DELETE FROM processed_events WHERE event_id = ANY($1::UUID[])',
                    [row['event_id'] for row in event_ids],
                )
            await conn.execute(
                "DELETE FROM outbox WHERE (payload->>'item_id')::INTEGER = $1", item_id,
            )
            await conn.execute('DELETE FROM moderation_results WHERE item_id = $1', item_id)
        finally:
            await conn.close()

    asyncio.run(cleanup())


def create_task(item_id):
    response = client.post('/async_predict', json={'item_id': item_id})
    assert response.status_code == 202, response.text
    return response.json()['task_id']

@pytest.mark.integration
def test_async_predict_creates_task_and_event(moderation_records):
    response = client.post(
        '/async_predict', json={'item_id': moderation_records['item_id']},
        headers={'X-Request-ID': 'moderation-trace-test'},
    )
    assert response.status_code == 202
    assert response.headers['X-Request-ID'] == 'moderation-trace-test'
    task_id = response.json()['task_id']

    async def inspect():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            task = await conn.fetchrow('SELECT * FROM moderation_results WHERE id = $1', task_id)
            event = await conn.fetchrow(
                "SELECT * FROM outbox WHERE (payload->>'task_id')::BIGINT = $1", task_id
            )
            return task, event
        finally:
            await conn.close()

    task, event = asyncio.run(inspect())
    assert task['status'] == 'pending'
    assert task['is_violation'] is None
    assert event['topic'] == 'moderation.requests'
    assert event['key'] == str(moderation_records['item_id'])
    assert json.loads(event['payload'])['task_id'] == task_id
    assert event['published_at'] is None
    assert event['trace_id'] == 'moderation-trace-test'


@pytest.mark.parametrize('body', [None, {}, {'item_id': -1}, {'item_id': '12'},
                                  {'item_id': 2.5}, {'item_id': True}])
def test_async_predict_invalid_body(body):
    response = client.post('/async_predict', json=body)
    assert response.status_code == 400

@pytest.mark.integration
def test_async_predict_missing_item(missing_ids):
    response = client.post('/async_predict', json={'item_id': missing_ids['item_id']})
    assert response.status_code == 404

@pytest.mark.integration
def test_outbox_failure_rolls_back_task(moderation_records):
    item_id = moderation_records['item_id']
    with patch.object(ModerationRepository, 'create_event', new_callable=AsyncMock) as mock:
        mock.side_effect = RuntimeError('outbox unavailable')
        response = client.post('/async_predict', json={'item_id': item_id})
    assert response.status_code == 500

    async def count():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            return await conn.fetchval(
                'SELECT count(*) FROM moderation_results WHERE item_id = $1', item_id
            )
        finally:
            await conn.close()

    assert asyncio.run(count()) == 0


@pytest.mark.parametrize('status,violation,error', [
    ('pending', None, None),
    ('completed', True, None),
    ('failed', None, 'model error'),
])
@pytest.mark.integration
def test_moderation_result_all_states(moderation_records, status, violation, error):
    task_id = create_task(moderation_records['item_id'])

    async def update():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            if status != 'pending':
                await conn.execute(
                    '''UPDATE moderation_results SET status = $2, is_violation = $3,
                       error_message = $4, processed_at = now() WHERE id = $1''',
                    task_id, status, violation, error,
                )
        finally:
            await conn.close()

    asyncio.run(update())
    response = client.get(f'/moderation_result/{task_id}')
    assert response.status_code == 200
    assert response.json() == {
        'task_id': task_id, 'status': status,
        'is_violation': violation, 'error_message': error,
    }


@pytest.mark.parametrize('identifier', ['abc', '-1', '1.5', '2147483648', str(10**30)])
def test_invalid_task_id(identifier):
    assert client.get(f'/moderation_result/{identifier}').status_code == 400

@pytest.mark.integration
def test_unknown_task_id():
    assert client.get('/moderation_result/2147483647').status_code == 404

@pytest.mark.integration
def test_relay_publishes_once_and_marks(moderation_records):
    response = client.post('/async_predict', json={'item_id': moderation_records['item_id']})
    assert response.status_code == 202
    trace_id = response.headers['X-Request-ID']
    assert UUID(trace_id).version == 4
    task_id = response.json()['task_id']
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    first = asyncio.run(outbox_relay.publish_batch(producer))
    assert first >= 1
    assert producer.send_and_wait.await_count >= 1
    sent = next(
        call.kwargs for call in producer.send_and_wait.await_args_list
        if call.kwargs['value']['task_id'] == task_id
    )
    assert sent['headers'] == [('trace_id', trace_id.encode('ascii'))]
    count = producer.send_and_wait.await_count
    second = asyncio.run(outbox_relay.publish_batch(producer))
    assert second == 0
    assert producer.send_and_wait.await_count == count

@pytest.mark.integration
def test_worker_same_event_only_predicts_once(moderation_records):
    task_id = create_task(moderation_records['item_id'])
    async def get_event_id():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            return await conn.fetchval(
                "SELECT event_id FROM outbox WHERE (payload->>'task_id')::BIGINT = $1",
                task_id,
            )
        finally:
            await conn.close()
    event = {'event_id': str(asyncio.run(get_event_id())), 'task_id': task_id,
             'item_id': moderation_records['item_id'], 'created_at': '2026-01-01T00:00:00Z'}
    service = SimpleNamespace(predict=Mock(return_value=True))
    assert asyncio.run(worker.handle_event(event, service)) is True
    assert asyncio.run(worker.handle_event(event, service)) is False
    service.predict.assert_called_once()
    response = client.get(f'/moderation_result/{task_id}')
    assert response.json()['status'] == 'completed'
    assert response.json()['is_violation'] is True


def test_retry_twice_then_success():
    before = REGISTRY.get_sample_value("moderation_retries_total")
    error = worker.TemporaryModerationError('temporary')
    with patch.object(worker, 'handle_event', new_callable=AsyncMock) as handle, \
         patch.object(worker.asyncio, 'sleep', new_callable=AsyncMock) as sleep:
        handle.side_effect = [error, error, True]
        result, attempts = asyncio.run(worker.handle_with_retry({'task_id': 1}))
    assert (result, attempts) == (True, 3)
    assert sleep.await_count == 2
    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2


@pytest.mark.parametrize('attempt', [0, 1, 2, 3, 10, 30])
def test_backoff_within_bounds(attempt):
    with patch.object(worker.random, 'uniform', return_value=worker.JITTER):
        actual = worker.backoff_delay(attempt)
    expected_base = min(worker.BASE_DELAY * 2 ** attempt, worker.MAX_DELAY)
    assert expected_base <= actual <= expected_base + worker.JITTER


def test_backoff_grows_until_cap():
    with patch.object(worker.random, 'uniform', return_value=0):
        values = [worker.backoff_delay(i) for i in range(7)]
    assert values == sorted(values)
    assert values[-1] == worker.MAX_DELAY


def kafka_message(event):
    return SimpleNamespace(
        value=json.dumps(event).encode(), key=str(event.get('item_id', '')).encode(),
        topic='moderation.requests', partition=0, offset=123,
    )


@pytest.mark.integration
def test_permanent_failure_goes_to_dlq_without_retry(moderation_records):
    task_id = create_task(moderation_records['item_id'])
    event = {'event_id': str(uuid4()), 'task_id': task_id,
             'item_id': moderation_records['item_id'], 'created_at': '2026-01-01T00:00:00Z'}
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    with patch.object(worker, 'handle_with_retry', new_callable=AsyncMock) as handle:
        handle.side_effect = worker.PermanentModerationError('deleted item')
        asyncio.run(worker.process_message(producer, kafka_message(event)))
    assert handle.await_count == 1
    assert producer.send_and_wait.await_count == 1
    assert producer.send_and_wait.await_args.args[0] == 'moderation.requests.dlq'
    assert producer.send_and_wait.await_args.kwargs['value']['attempts'] == 1
    assert client.get(f'/moderation_result/{task_id}').json()['status'] == 'failed'

@pytest.mark.integration
def test_exhausted_retries_go_to_dlq(moderation_records):
    before_retries = REGISTRY.get_sample_value("moderation_retries_total")
    before_dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    task_id = create_task(moderation_records['item_id'])
    event = {'event_id': str(uuid4()), 'task_id': task_id,
             'item_id': moderation_records['item_id'], 'created_at': '2026-01-01T00:00:00Z'}
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    with patch.object(worker, 'handle_event', new_callable=AsyncMock) as handle, \
         patch.object(worker.asyncio, 'sleep', new_callable=AsyncMock):
        handle.side_effect = worker.TemporaryModerationError('db down')
        asyncio.run(worker.process_message(producer, kafka_message(event)))
    assert handle.await_count == 3
    assert REGISTRY.get_sample_value("moderation_retries_total") - before_retries == 2
    assert REGISTRY.get_sample_value("moderation_dlq_total") - before_dlq == 1
    assert producer.send_and_wait.await_args.kwargs['value']['attempts'] == 3
    assert client.get(f'/moderation_result/{task_id}').json()['status'] == 'failed'

@pytest.mark.integration
def test_audit_for_simple_predict(moderation_records, tmp_path, monkeypatch):
    target = tmp_path / 'predictions.jsonl'
    monkeypatch.setattr(audit, 'AUDIT_FILE', target)
    response = client.post('/simple_predict', params={'item_id': moderation_records['item_id']})
    assert response.status_code == 200
    record = json.loads(target.read_text().splitlines()[0])
    assert record['item_id'] == moderation_records['item_id']
    assert record['endpoint'] == '/simple_predict'
    assert record['trace_id'] == response.headers['X-Request-ID']
    assert record['result'] is True

@pytest.mark.integration
def test_audit_failure_does_not_change_api_result(moderation_records, monkeypatch, tmp_path):
    # Opening an existing directory as a file raises OSError.
    monkeypatch.setattr(audit, 'AUDIT_FILE', tmp_path)
    response = client.post('/simple_predict', params={'item_id': moderation_records['item_id']})
    assert response.status_code == 200


def test_audit_for_predict(tmp_path, monkeypatch):
    target = tmp_path / 'predict.jsonl'
    monkeypatch.setattr(audit, 'AUDIT_FILE', target)
    response = client.post('/predict', json={
        'seller_id': 10, 'is_verified_seller': True, 'item_id': 7,
        'name': 'Chair', 'description': 'A chair', 'category': 3, 'images_qty': 0,
    })
    assert response.status_code == 200
    record = json.loads(target.read_text().splitlines()[0])
    assert record['endpoint'] == '/predict'
    assert record['result'] is False

@pytest.mark.integration
def test_dlq_failure_is_not_swallowed(moderation_records):
    task_id = create_task(moderation_records['item_id'])
    event = {'event_id': str(uuid4()), 'task_id': task_id,
             'item_id': moderation_records['item_id'], 'created_at': '2026-01-01T00:00:00Z'}
    producer = SimpleNamespace(send_and_wait=AsyncMock(side_effect=RuntimeError('Kafka down')))
    with patch.object(worker, 'handle_with_retry', new_callable=AsyncMock) as handle:
        handle.side_effect = worker.PermanentModerationError('invalid task')
        with pytest.raises(RuntimeError, match='Kafka down'):
            asyncio.run(worker.process_message(producer, kafka_message(event)))


def test_monitor_writes_db_error(tmp_path, monkeypatch):
    from jobs import moderation_monitor as monitor
    target = tmp_path / 'monitor.jsonl'
    monkeypatch.setattr(monitor, 'LOG_FILE', target)
    with patch.object(monitor, 'collect_metrics', new_callable=AsyncMock) as collect:
        collect.side_effect = ConnectionError('PostgreSQL unavailable')
        result = asyncio.run(monitor.run_once())
    assert result['ok'] is False
    assert 'PostgreSQL unavailable' in result['error']
    assert json.loads(target.read_text())['ok'] is False


def test_openapi_documents_actual_response_codes():
    schema = app.openapi()['paths']
    assert set(schema['/predict']['post']['responses']) == {
    '200', '400', '500', '503'
}
    assert set(schema['/simple_predict']['post']['responses']) == {
    '200', '400', '404', '500', '503'
}
    assert set(schema['/async_predict']['post']['responses']) == {'202', '400', '404', '409', '500', '503'}
    assert set(schema['/moderation_result/{task_id}']['get']['responses']) == {'200', '400', '404', '500', '503'}

@pytest.mark.integration
def test_worker_temporary_model_errors_then_completes(moderation_records):
    """Full DB transaction is rolled back on each transient inference failure."""
    task_id = create_task(moderation_records['item_id'])
    async def get_event_id():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            return await conn.fetchval(
                "SELECT event_id FROM outbox WHERE (payload->>'task_id')::BIGINT = $1", task_id
            )
        finally:
            await conn.close()
    event = {'event_id': str(asyncio.run(get_event_id())), 'task_id': task_id,
             'item_id': moderation_records['item_id'], 'created_at': '2026-01-01T00:00:00Z'}
    model = SimpleNamespace(predict=Mock(side_effect=[RuntimeError('busy'),
                                                    RuntimeError('busy'), False]))

    # Disable ML inference delay, but keep Kafka retry delays mocked
    with patch.object(worker, 'inference_delay', new_callable=AsyncMock):
        with patch.object(worker.asyncio, 'sleep', new_callable=AsyncMock) as sleep:
            result, attempts = asyncio.run(
                worker.handle_with_retry(event, model)
            )


    assert (result, attempts) == (True, 3)
    assert model.predict.call_count == 3
    assert sleep.await_count == 2

    # Check that the final prediction was saved correctly.
    completed = client.get(f'/moderation_result/{task_id}').json()
    assert completed['status'] == 'completed'
    assert completed['is_violation'] is False





def test_database_unavailable_does_not_ack_message():
    """If failure cannot be saved, Kafka message must not be acknowledged."""
    event = {
        'event_id': str(uuid4()),
        'task_id': 123,
        'item_id': 456,
        'created_at': '2026-01-01T00:00:00Z',
    }
    producer = SimpleNamespace(send_and_wait=AsyncMock())

    with patch.object(
        worker, 'handle_with_retry', new_callable=AsyncMock
    ) as handle, patch.object(
        worker, 'mark_failed', new_callable=AsyncMock
    ) as mark_failed:
        handle.side_effect = worker.TemporaryModerationError(
            'Database unavailable'
        )
        mark_failed.side_effect = ConnectionError(
            'Database still unavailable'
        )

        with pytest.raises(
            ConnectionError, match='Database still unavailable'
        ):
            asyncio.run(
                worker.process_message(producer, kafka_message(event))
            )

    producer.send_and_wait.assert_not_awaited()


def test_dlq_failure_prevents_successful_processing():
    """An unavailable DLQ must not count as successful processing."""
    event = {
        'event_id': str(uuid4()),
        'task_id': 123,
        'item_id': 456,
        'created_at': '2026-01-01T00:00:00Z',
    }
    producer = SimpleNamespace(
        send_and_wait=AsyncMock(
            side_effect=RuntimeError('DLQ unavailable')
        )
    )

    with patch.object(
        worker, 'handle_with_retry', new_callable=AsyncMock
    ) as handle, patch.object(
        worker, 'mark_failed', new_callable=AsyncMock
    ):
        handle.side_effect = worker.PermanentModerationError(
            'Invalid event'
        )

        with pytest.raises(RuntimeError, match='DLQ unavailable'):
            asyncio.run(
                worker.process_message(producer, kafka_message(event))
            )

@pytest.mark.integration
def test_monitor_alert_for_old_pending_task(moderation_records):
    """Pending task older than ten minutes must trigger an alert."""
    from jobs import moderation_monitor as monitor

    task_id = create_task(moderation_records['item_id'])

    async def make_task_old_and_collect():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            await conn.execute(
                """
                UPDATE moderation_results
                SET created_at = now() - interval '11 minutes'
                WHERE id = $1
                """,
                task_id,
            )
        finally:
            await conn.close()

        return await monitor.collect_metrics()

    metrics = asyncio.run(make_task_old_and_collect())

    assert metrics['pending_count'] >= 1
    assert metrics['oldest_pending_seconds'] >= 600
    assert metrics['alert'] is True


@pytest.mark.parametrize('bad_id', [2_147_483_648, 10**30])
def test_async_predict_rejects_postgres_integer_overflow(bad_id):
    response = client.post('/async_predict', json={'item_id': bad_id})
    assert response.status_code == 400


@pytest.mark.parametrize('bad_id', [2_147_483_648, 10**30])
def test_moderation_result_rejects_postgres_integer_overflow(bad_id):
    response = client.get(f'/moderation_result/{bad_id}')
    assert response.status_code == 400


@pytest.mark.integration
def test_async_predict_rejects_closed_item(moderation_records):
    """A closed item cannot be submitted for moderation."""

    item_id = moderation_records["item_id"]

    # Close the item.
    close_response = client.post(
        "/close",
        params={"item_id": item_id},
    )
    assert close_response.status_code == 200

    # Try to create a new moderation task.
    response = client.post(
        "/async_predict",
        json={"item_id": item_id},
    )

    assert response.status_code == 409
    assert response.json() == {"detail": "Item is closed"}


@pytest.mark.integration
def test_worker_does_not_predict_closed_item(moderation_records):
    """Worker must not run inference for a closed item."""

    item_id = moderation_records["item_id"]

    # Create a moderation task while the item is open.
    task_id = create_task(item_id)

    event = {
        "event_id": str(uuid4()),
        "task_id": task_id,
        "item_id": item_id,
        "created_at": "2026-01-01T00:00:00Z",
    }

    # Close the item before the worker processes the event.
    close_response = client.post(
        "/close",
        params={"item_id": item_id},
    )
    assert close_response.status_code == 200

    # Mock the ML model.
    service = SimpleNamespace(
        predict=Mock(return_value=True)
    )

    # The worker must reject the old event.
    with pytest.raises(worker.PermanentModerationError):
        asyncio.run(worker.handle_event(event, service))

    # The important check: inference was never called.
    service.predict.assert_not_called()




def test_inference_delay_range():
    """Inference samples within the configured delay bounds."""

    async def check():
        with patch.object(
            worker.random,
            "uniform",
            return_value=2.5,
        ) as random_uniform:
            with patch.object(
                worker.asyncio,
                "sleep",
                new_callable=AsyncMock,
            ) as sleep:
                await real_inference_delay()

        random_uniform.assert_called_once_with(
            config.MODEL_DELAY_MIN_S, config.MODEL_DELAY_MAX_S
        )
        sleep.assert_awaited_once_with(2.5)

    asyncio.run(check())





@pytest.mark.integration
def test_close_redis_unavailable(moderation_records):
    """Redis failure after DB commit returns 503."""

    item_id = moderation_records["item_id"]

    # Create a moderation task so Redis invalidation is attempted.
    task_id = create_task(item_id)

    with patch(
        "repositories.redis_storage.RedisStorage.delete",
        new_callable=AsyncMock,
        side_effect=ConnectionError("Redis unavailable"),
    ):
        response = client.post(
            "/close",
            params={"item_id": item_id},
        )

    assert response.status_code == 503
    assert response.json() == {
        "detail": "Item closed, but cache invalidation failed"
    }

    async def verify():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            closed = await conn.fetchval(
                "SELECT is_closed FROM items WHERE id = $1",
                item_id,
            )
            result = await conn.fetchrow(
                "SELECT id FROM moderation_results WHERE id = $1",
                task_id,
            )
            return closed, result
        finally:
            await conn.close()

    closed, result = asyncio.run(verify())

    assert closed is True
    assert result is None


    # Repeat closing after Redis becomes available again
    retry_response = client.post(
        "/close",
        params={"item_id": item_id},
    )
    assert retry_response.status_code == 200
    assert retry_response.json() is True

    async def check_queue():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            return await conn.fetchval(
                """
                SELECT COUNT(*)
                FROM redis_invalidation_queue
                WHERE item_id = $1
                """,
                item_id,
            )
        finally:
            await conn.close()

    assert asyncio.run(check_queue()) == 0


@pytest.mark.parametrize(
    "raw",
    [b"{", b"null", b"[]", None, b"\xff", b'{"task_id":100000000000000000000000}'],
)
def test_malformed_kafka_message_reaches_dlq_without_touching_db(raw):
    message = kafka_message({})
    message.value = raw
    message.key = b"\xff"
    producer = SimpleNamespace(send_and_wait=AsyncMock())

    with patch.object(worker, "mark_failed", new_callable=AsyncMock) as mark_failed:
        assert asyncio.run(worker.process_message(producer, message)) is False
        mark_failed.assert_not_awaited()

    sent = producer.send_and_wait.await_args
    assert sent.args == ("moderation.requests.dlq",)
    assert sent.kwargs["key"] == message.key
    assert sent.kwargs["value"]["attempts"] == 1
    assert sent.kwargs["value"]["source"]["offset"] == message.offset
    if raw == b"\xff":
        assert sent.kwargs["value"]["original_base64"] == "/w=="


def test_dlq_reports_actual_attempt_when_error_becomes_permanent():
    event = {
        "event_id": str(uuid4()), "task_id": 11, "item_id": 17,
        "created_at": "2026-01-01T00:00:00Z",
    }
    producer = SimpleNamespace(send_and_wait=AsyncMock())
    with patch.object(worker, "handle_event", new_callable=AsyncMock) as handle, \
         patch.object(worker, "mark_failed", new_callable=AsyncMock) as mark_failed, \
         patch.object(worker.asyncio, "sleep", new_callable=AsyncMock) as sleep:
        handle.side_effect = [
            worker.TemporaryModerationError("transient"),
            worker.PermanentModerationError("closed"),
        ]
        assert asyncio.run(worker.process_message(producer, kafka_message(event))) is False

    assert sleep.await_count == 1
    assert handle.await_count == 2
    assert mark_failed.await_args.args[:2] == (11, 17)
    assert producer.send_and_wait.await_args.kwargs["value"]["attempts"] == 2


@pytest.mark.integration
def test_invalid_timestamp_only_marks_task_with_matching_outbox(moderation_records):
    task_id = create_task(moderation_records["item_id"])
    item_id = moderation_records["item_id"]

    async def check():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            event_id = await conn.fetchval(
                "SELECT event_id FROM outbox WHERE payload->>'task_id' = $1", str(task_id),
            )
            producer = SimpleNamespace(send_and_wait=AsyncMock())
            event = {
                "event_id": str(uuid4()), "task_id": task_id, "item_id": item_id,
                "created_at": "invalid",
            }
            assert await worker.process_message(producer, kafka_message(event)) is False
            sql = "SELECT status FROM moderation_results WHERE id = $1"
            assert await conn.fetchval(sql, task_id) == "pending"
            event["event_id"] = str(event_id)
            assert await worker.process_message(producer, kafka_message(event)) is False
            assert await conn.fetchval(sql, task_id) == "failed"
        finally:
            await conn.close()

    asyncio.run(check())


@pytest.mark.integration
def test_close_can_finish_while_worker_waits_for_model(moderation_records, monkeypatch):
    item_id = moderation_records["item_id"]
    task_id = create_task(item_id)

    async def check():
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            event_id = await conn.fetchval(
                "SELECT event_id FROM outbox WHERE payload->>'task_id' = $1", str(task_id),
            )
        finally:
            await conn.close()

        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_inference():
            started.set()
            await release.wait()

        monkeypatch.setattr(worker, "inference_delay", slow_inference)
        event = {
            "event_id": str(event_id), "task_id": task_id, "item_id": item_id,
            "created_at": "2026-01-01T00:00:00Z",
        }
        processing = asyncio.create_task(worker.handle_event(event))
        try:
            await asyncio.wait_for(started.wait(), 1)
            response = await asyncio.wait_for(
                asyncio.to_thread(client.post, "/close", params={"item_id": item_id}), 1,
            )
            assert response.status_code == 200
        finally:
            release.set()
            with pytest.raises(worker.PermanentModerationError, match="missing or closed"):
                await processing

        conn = await asyncpg.connect(DATABASE_URL)
        try:
            assert await conn.fetchval(
                "SELECT count(*) FROM processed_events WHERE event_id = $1", event_id,
            ) == 0
        finally:
            await conn.close()

    asyncio.run(check())
