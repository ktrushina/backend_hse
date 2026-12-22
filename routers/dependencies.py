"""Adapters from FastAPI application state to service dependencies."""

from contextlib import asynccontextmanager
from functools import partial

from fastapi import Request

from clients.postgres import connection
from clients.redis import redis_client


def database_for(request: Request):
    return partial(connection, getattr(request.app.state, "db_pool", None))


@asynccontextmanager
async def cache_for(request: Request):
    cache = getattr(request.app.state, "redis", None)
    if cache is not None:
        yield cache
    else:
        async with redis_client() as client:
            yield client
