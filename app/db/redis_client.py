from __future__ import annotations

import redis.asyncio as aioredis


async def create_redis_client(redis_url: str) -> aioredis.Redis:
    """Create an async Redis TCP client with connection pooling."""
    client = aioredis.from_url(
        redis_url,
        encoding="utf-8",
        decode_responses=True,
        max_connections=20,
        socket_timeout=10.0,
        socket_connect_timeout=5.0,
    )
    await client.ping()
    return client
