from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import config
from main import app
from repositories.items import ItemRepository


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
