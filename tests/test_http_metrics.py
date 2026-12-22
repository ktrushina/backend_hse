from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from main import app


client = TestClient(app, raise_server_exceptions=False)


def get_counter_value(method, path, status):
    """Read the current HTTP request counter."""

    return REGISTRY.get_sample_value(
        "http_requests_total",
        {
            "method": method,
            "path": path,
            "status": str(status),
        },
    ) or 0.0


def get_in_flight_value():
    """Read the number of requests currently being processed."""

    return REGISTRY.get_sample_value(
        "http_in_flight_requests"
    ) or 0.0


def test_http_requests_counter():
    """A successful request increments the HTTP counter."""

    before = get_counter_value("GET", "/", 200)

    response = client.get("/")

    after = get_counter_value("GET", "/", 200)

    assert response.status_code == 200
    assert after - before == 1


def test_unmatched_route():
    """An unknown route must use path='unmatched'."""

    before = get_counter_value("GET", "unmatched", 404)

    response = client.get("/this-route-does-not-exist")

    after = get_counter_value("GET", "unmatched", 404)

    assert response.status_code == 404
    assert after - before == 1


def test_route_template(monkeypatch):
    """Different IDs on the real moderation route share one series."""
    from unittest.mock import AsyncMock
    from repositories.cached_moderation import CachedModerationRepository

    monkeypatch.setattr(CachedModerationRepository, "get_task", AsyncMock(return_value=None))
    path = "/moderation_result/{task_id}"
    before = get_counter_value("GET", path, 404)
    for task_id in (1, 2):
        assert client.get(f"/moderation_result/{task_id}").status_code == 404
        assert get_counter_value("GET", f"/moderation_result/{task_id}", 404) == 0
    assert get_counter_value("GET", path, 404) - before == 2


def test_unhandled_exception():
    """Unhandled exceptions count as 500 and release in-flight gauge."""

    async def failing_handler():
        raise RuntimeError("Test exception")

    path = "/_test_metrics_failure"

    app.add_api_route(
        path,
        failing_handler,
        methods=["GET"],
        include_in_schema=False,
    )

    try:
        before_errors = get_counter_value("GET", path, 500)
        before_in_flight = get_in_flight_value()

        response = client.get(path, headers={"X-Request-ID": "test-error-id"})

        after_errors = get_counter_value("GET", path, 500)
        after_in_flight = get_in_flight_value()

        assert response.status_code == 500
        assert response.headers["X-Request-ID"] == "test-error-id"

        # The exception must be counted as a server error.
        assert after_errors - before_errors == 1

        # The request must not remain marked as active.
        assert after_in_flight == before_in_flight

    finally:
        app.router.routes = [
            route
            for route in app.router.routes
            if getattr(route, "path", None) != path
        ]
