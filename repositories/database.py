import os

from contextlib import asynccontextmanager
from collections.abc import AsyncIterator

import asyncpg

from fastapi import HTTPException, Request

from observability.metrics import DB_POOL_ACTIVE, DB_POOL_MAX


DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5435/hw",
)

DB_POOL_MIN_SIZE = int(os.getenv("DB_POOL_MIN_SIZE", "0"))
DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", "10"))
DB_POOL_MAX.set(DB_POOL_MAX_SIZE)
DB_ACQUIRE_TIMEOUT_S = float(
    os.getenv("DB_ACQUIRE_TIMEOUT_S", "0.2")
)


@asynccontextmanager
async def db_connection(
    request: Request,
) -> AsyncIterator[asyncpg.Connection]:
    """
    Obtain a PostgreSQL connection.

    In the running application, use the shared connection pool.
    In tests without lifespan, preserve the legacy direct connection.
    """

    pool = getattr(request.app.state, "db_pool", None)

    if pool is None:
        # Compatibility with existing tests without lifespan.
        try:
            conn = await asyncpg.connect(DATABASE_URL, timeout=DB_ACQUIRE_TIMEOUT_S)

        except Exception as exc:
            raise HTTPException(
                status_code=503,
                detail="Database temporarily unavailable",
            ) from exc

        try:
            yield conn

        finally:
            await conn.close()

        return

    # Normal application path: obtain a connection from the pool.
    try:
        conn = await pool.acquire(
            timeout=DB_ACQUIRE_TIMEOUT_S,
        )

    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail="Database temporarily unavailable",
        ) from exc

    DB_POOL_ACTIVE.inc()
    try:
        yield conn
    finally:
        try:
            await pool.release(conn)
        finally:
            DB_POOL_ACTIVE.dec()
