"""Redis client for the optional prediction cache."""

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

import config


def redis_client() -> Redis:
    return Redis.from_url(
        config.REDIS_URL,
        socket_connect_timeout=config.REDIS_TIMEOUT_S,
        socket_timeout=config.REDIS_TIMEOUT_S,
        retry=Retry(NoBackoff(), 0),
    )
