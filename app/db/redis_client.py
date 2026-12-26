from __future__ import annotations

import redis.asyncio as aioredis


async def create_redis_client(redis_url: str) -> aioredis.Redis:
    """Create an async Redis TCP client backed by a blocking connection pool."""
    pool = aioredis.BlockingConnectionPool.from_url(
        redis_url,
        encoding="utf-8",
        decode_responses=True,
        max_connections=22,
        timeout=10.0,
        socket_timeout=10.0,
        socket_connect_timeout=5.0,
    )
    client = aioredis.Redis(connection_pool=pool)
    await client.ping()
    return client
