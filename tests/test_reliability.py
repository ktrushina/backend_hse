import asyncio
from threading import Event
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import config
from main import app
from repositories.items import ItemRepository
from routers.predict import get_prediction_service


client = TestClient(app)
ITEM = {
    "seller_id": 1,
    "is_verified_seller": True,
    "item_id": 1,
    "name": "Test item",
    "description": "Description",
    "category": 1,
    "images_qty": 0,
}


def counter(name, labels):
    return REGISTRY.get_sample_value(name, labels) or 0


def test_model_timeout_returns_503(monkeypatch):
    monkeypatch.setattr(config, "MODEL_DELAY_MIN_S", 0.1)
    monkeypatch.setattr(config, "MODEL_DELAY_MAX_S", 0.1)
    monkeypatch.setattr(config, "MODEL_TIMEOUT_S", 0.01)
    labels = {"result": "timeout"}
    before = counter("model_predictions_total", labels)

    response = client.post("/predict", json=ITEM)

    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert counter("model_predictions_total", labels) - before == 1


def mock_pool(monkeypatch, acquire_error=None):
    pool = Mock(
        acquire=AsyncMock(return_value=AsyncMock(), side_effect=acquire_error),
        release=AsyncMock(),
    )
    monkeypatch.setattr(app.state, "db_pool", pool, raising=False)
    return pool


def test_simple_predict_when_redis_is_unavailable(monkeypatch):
    mock_pool(monkeypatch)
    monkeypatch.setattr(ItemRepository, "get_prediction_data", AsyncMock(return_value=ITEM))
    cache = Mock(
        get=AsyncMock(side_effect=[ConnectionError("down"), b"0"]),
        set=AsyncMock(side_effect=ConnectionError("down")),
    )
    monkeypatch.setattr(app.state, "redis", cache, raising=False)
    before = counter("cache_requests_total", {"result": "error"})
    hits = counter("cache_requests_total", {"result": "hit"})

    response = client.post("/simple_predict?item_id=1")
    recovered = client.post("/simple_predict?item_id=1")
    assert response.status_code == recovered.status_code == 200
    assert response.json() is recovered.json() is False
    assert counter("cache_requests_total", {"result": "error"}) - before == 2
    assert counter("cache_requests_total", {"result": "hit"}) - hits == 1


def test_exhausted_pool_returns_503(monkeypatch):
    pool = mock_pool(monkeypatch, acquire_error=TimeoutError())
    response = client.post("/simple_predict?item_id=1")
    assert response.status_code == 503
    assert pool.acquire.await_args.kwargs["timeout"] > 0
    pool.release.assert_not_awaited()


@pytest.mark.parametrize(
    ("db_error", "redis_error", "code", "body"),
    [
        (None, None, 200, {"status": "ok"}),
        (TimeoutError(), None, 503, {"status": "unavailable", "dependency": "postgresql"}),
        (None, ConnectionError(), 200, {"status": "degraded", "dependency": "redis"}),
    ],
)
def test_health_checks(monkeypatch, db_error, redis_error, code, body):
    pool = mock_pool(monkeypatch, acquire_error=db_error)
    ping = AsyncMock(side_effect=redis_error)
    monkeypatch.setattr(app.state, "redis", Mock(ping=ping), raising=False)
    labels = {"method": "GET", "path": "/health/ready", "status": str(code)}
    before = counter("http_requests_total", labels)

    assert client.get("/health/live").status_code == 200
    pool.acquire.assert_not_awaited()
    ping.assert_not_awaited()

    ready = client.get("/health/ready")
    assert ready.status_code == code
    assert ready.json() == body
    assert counter("http_requests_total", labels) == before


def test_model_capacity_is_shared_by_both_endpoints(monkeypatch):
    monkeypatch.setattr(config, "MODEL_QUEUE_TIMEOUT_S", 0.02)
    monkeypatch.setattr(config, "MODEL_TIMEOUT_S", 1)
    monkeypatch.setattr(config, "MODEL_CACHE_ENABLED", False)
    monkeypatch.setattr(ItemRepository, "get_prediction_data", AsyncMock(return_value=ITEM))
    mock_pool(monkeypatch)
    started = Event()
    finish = Event()

    class BlockingService:
        def predict(self, request):
            started.set()
            assert finish.wait(2)
            return False

    monkeypatch.setitem(app.dependency_overrides, get_prediction_service, BlockingService)

    async def check():
        monkeypatch.setattr(app.state, "model_limiter", asyncio.Semaphore(1), raising=False)
        rejected = REGISTRY.get_sample_value("model_rejected_total")
        active = REGISTRY.get_sample_value("model_in_flight")
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            first = asyncio.create_task(client.post("/predict", json=ITEM))
            try:
                assert await asyncio.to_thread(started.wait, 1)
                assert REGISTRY.get_sample_value("model_in_flight") == active + 1
                response = await client.post(
                    "/simple_predict?item_id=1", headers={"X-Request-ID": "busy-request"},
                )
                assert response.status_code == 503
                assert response.headers["Retry-After"] == "1"
                assert response.headers["X-Request-ID"] == "busy-request"
                assert REGISTRY.get_sample_value("model_rejected_total") == rejected + 1
            finally:
                finish.set()
                assert (await first).status_code == 200

            assert REGISTRY.get_sample_value("model_in_flight") == active
            assert (await client.post("/simple_predict?item_id=1")).status_code == 200

    asyncio.run(check())


def test_model_timeout_keeps_slot_until_thread_finishes(monkeypatch):
    monkeypatch.setattr(config, "MODEL_QUEUE_TIMEOUT_S", 0.01)
    monkeypatch.setattr(config, "MODEL_TIMEOUT_S", 0.1)
    started = Event()
    finish = Event()

    class SlowService:
        def predict(self, request):
            started.set()
            assert finish.wait(2)
            return False

    monkeypatch.setitem(app.dependency_overrides, get_prediction_service, SlowService)

    async def check():
        limiter = asyncio.Semaphore(1)
        monkeypatch.setattr(app.state, "model_limiter", limiter, raising=False)
        active = REGISTRY.get_sample_value("model_in_flight")
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            try:
                response = await client.post("/predict", json=ITEM)
                assert started.is_set()
                assert response.status_code == 503
                assert "Retry-After" not in response.headers
                assert limiter.locked()
                assert REGISTRY.get_sample_value("model_in_flight") == active + 1
                rejected = await client.post("/predict", json=ITEM)
                assert rejected.headers["Retry-After"] == "1"
            finally:
                finish.set()
                async with asyncio.timeout(1):
                    await limiter.acquire()
                limiter.release()
            assert REGISTRY.get_sample_value("model_in_flight") == active

    asyncio.run(check())
