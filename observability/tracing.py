"""Request context and JSON logging shared by API, relay, and worker."""

import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from logging.config import dictConfig
from pathlib import Path
from uuid import uuid4

from starlette.datastructures import Headers, MutableHeaders


TRACE_ID = ContextVar("trace_id", default=None)
REQUEST_ID_HEADER = "X-Request-ID"
KAFKA_TRACE_HEADER = "trace_id"
LOG_CONFIG = Path(__file__).with_name("logging.json")


def valid_trace_id(value: str | None) -> bool:
    return bool(value and value.strip() and len(value) <= 128 and value.isascii() and value.isprintable())


@contextmanager
def trace_context(trace_id: str | None):
    token = TRACE_ID.set(trace_id)
    try:
        yield
    finally:
        TRACE_ID.reset(token)


def kafka_headers():
    trace_id = TRACE_ID.get()
    return [(KAFKA_TRACE_HEADER, trace_id.encode("ascii"))] if trace_id else []


def kafka_trace_id(headers):
    for name, value in headers or ():
        if name == KAFKA_TRACE_HEADER and value is not None:
            trace_id = value.decode("ascii", errors="replace")
            if valid_trace_id(trace_id):
                return trace_id
    return None


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "trace_id": TRACE_ID.get(),
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False)


def configure_logging():
    access_log = logging.getLogger("uvicorn.access")
    access_disabled = not access_log.handlers and not access_log.propagate
    dictConfig(json.loads(LOG_CONFIG.read_text()))
    if access_disabled:
        access_log.propagate = False


class RequestTraceMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        trace_id = Headers(scope=scope).get(REQUEST_ID_HEADER)
        if not valid_trace_id(trace_id):
            trace_id = uuid4().hex
        scope.setdefault("state", {})["trace_id"] = trace_id

        async def send_with_trace(message):
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)[REQUEST_ID_HEADER] = trace_id
            await send(message)

        with trace_context(trace_id):
            try:
                await self.app(scope, receive, send_with_trace)
            except Exception:
                logging.getLogger("moderation.api").exception("Unhandled request error")
                raise
