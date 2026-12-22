"""Connection setup and bounded acquisition for PostgreSQL."""

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import asyncpg

import config

ConnectionFactory = Callable[[], AbstractAsyncContextManager[asyncpg.Connection]]


class DatabaseUnavailable(Exception):
    pass


async def connect():
    return await asyncpg.connect(config.DATABASE_URL, timeout=config.DB_CONNECT_TIMEOUT_S)


async def create_pool():
    return await asyncpg.create_pool(
        dsn=config.DATABASE_URL,
        min_size=config.DB_POOL_MIN_SIZE,
        max_size=config.DB_POOL_MAX_SIZE,
        timeout=config.DB_CONNECT_TIMEOUT_S,
        command_timeout=config.DB_COMMAND_TIMEOUT_S,
    )


@asynccontextmanager
async def connection(pool: asyncpg.Pool | None = None) -> AsyncIterator[asyncpg.Connection]:
    try:
        if pool is None:
            conn = await connect()
        else:
            conn = await pool.acquire(timeout=config.DB_ACQUIRE_TIMEOUT_S)
    except (OSError, asyncpg.PostgresError, TimeoutError) as exc:
        raise DatabaseUnavailable("Database temporarily unavailable") from exc

    try:
        yield conn
    except (OSError, asyncpg.PostgresConnectionError, TimeoutError) as exc:
        raise DatabaseUnavailable("Database temporarily unavailable") from exc
    finally:
        if pool is None:
            await conn.close()
        else:
            await pool.release(conn)
