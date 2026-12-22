import asyncio
import time

from contextlib import asynccontextmanager

import config

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from observability.tracing import REQUEST_ID_HEADER, RequestTraceMiddleware, configure_logging
from services.model_runner import ModelOverloaded

from clients.postgres import DatabaseUnavailable, create_pool
from clients.redis import redis_client
from routers.dependencies import database_for

from routers.predict import router as predict_router
from routers.simple_predict import router as simple_predict_router
from routers.async_predict import router as async_predict_router

from observability.metrics import (
    DB_POOL_ACTIVE,
    DB_POOL_MAX,
    HTTP_REQUESTS_TOTAL,
    HTTP_REQUEST_DURATION,
    HTTP_IN_FLIGHT_REQUESTS,
    register_api_cpu_metric,
)

register_api_cpu_metric()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Create the PostgreSQL connection pool on startup
    and close it on shutdown.
    """

    configure_logging()
    limit = config.MODEL_MAX_CONCURRENCY
    if limit < 0 or config.MODEL_QUEUE_TIMEOUT_S < 0:
        raise ValueError("Model concurrency and queue timeout must be nonnegative")
    app.state.model_limiter = asyncio.Semaphore(limit) if limit else None

    pool = await create_pool()
    app.state.db_pool = pool
    # Sample the pool itself so a handed-off slot cannot be counted twice.
    DB_POOL_ACTIVE.set_function(lambda: pool.get_size() - pool.get_idle_size())
    DB_POOL_MAX.set(config.DB_POOL_MAX_SIZE)

    try:
        async with redis_client() as cache:
            app.state.redis = cache
            yield
    finally:
        del app.state.model_limiter
        if hasattr(app.state, "redis"):
            del app.state.redis
        del app.state.db_pool
        DB_POOL_ACTIVE.set_function(lambda: 0)
        await pool.close()


app = FastAPI(
    title="Ad Moderation API",
    lifespan=lifespan,
)

app.include_router(predict_router)
app.include_router(simple_predict_router)
app.include_router(async_predict_router)


@app.middleware("http")
async def prometheus_middleware(request: Request, call_next):
    """
    Collect HTTP request count, duration, and in-flight metrics.
    """

    # Do not track Prometheus scrapes or health checks.
    if request.url.path == "/metrics" or request.url.path in {"/health/live", "/health/ready"}:
        return await call_next(request)

    method = request.method
    start_time = time.perf_counter()

    HTTP_IN_FLIGHT_REQUESTS.inc()

    status_code = 500

    try:
        response = await call_next(request)

        status_code = response.status_code

        return response

    finally:
        duration = time.perf_counter() - start_time

        route = request.scope.get("route")

        if route is not None:
            path = route.path
        else:
            path = "unmatched"

        HTTP_REQUESTS_TOTAL.labels(
            method=method,
            path=path,
            status=str(status_code),
        ).inc()

        HTTP_REQUEST_DURATION.labels(
            method=method,
            path=path,
        ).observe(duration)

        HTTP_IN_FLIGHT_REQUESTS.dec()


app.add_middleware(RequestTraceMiddleware)


@app.exception_handler(ModelOverloaded)
async def model_overloaded(request: Request, exc: ModelOverloaded):
    return JSONResponse(
        status_code=503,
        content={"detail": "Model busy. Retry later."},
        headers={"Retry-After": "1"},
    )


@app.exception_handler(DatabaseUnavailable)
async def database_unavailable(request: Request, exc: DatabaseUnavailable):
    return JSONResponse(status_code=503, content={"detail": str(exc)})


@app.exception_handler(Exception)
async def unexpected_error(request: Request, exc: Exception):
    # Starlette renders unhandled 500s outside user middleware.
    trace_id = getattr(request.state, "trace_id", None)
    headers = {REQUEST_ID_HEADER: trace_id} if trace_id else None
    return PlainTextResponse("Internal Server Error", status_code=500, headers=headers)


@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST,
    )


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(0.5):
            async with database_for(request)() as conn:
                await conn.fetchval("SELECT 1")
    except Exception:
        return JSONResponse(
            status_code=503, content={"status": "unavailable", "dependency": "postgresql"},
        )

    try:
        async with asyncio.timeout(0.5):
            await request.app.state.redis.ping()
    except Exception:
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:

    errors = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]

    return JSONResponse(
        status_code=400,
        content={"detail": "Invalid request data", "errors": errors},
    )


def custom_openapi():
    if app.openapi_schema:
        return app.openapi_schema

    schema = get_openapi(
        title=app.title,
        version=app.version,
        routes=app.routes,
    )

    # Убираем стандартный 422 там, где валидация возвращает 400
    for path in schema["paths"].values():
        for operation in path.values():
            responses = operation.get("responses", {})
            if "400" in responses:
                responses.pop("422", None)

    app.openapi_schema = schema

    return schema


app.openapi = custom_openapi