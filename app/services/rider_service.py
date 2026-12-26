from __future__ import annotations

import json
import time
import uuid

import asyncpg
import redis.asyncio as aioredis

from app.core.errors import AppError
from app.core.geo import estimate_eta_seconds, eta_minutes_from_seconds
from app.schemas.riders import RiderLocationAck, RiderLocationPing

_KNOWN_RIDERS_CACHE: set[tuple[int, str]] = set()


async def ingest_rider_location(
    *,
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    rider_id: uuid.UUID,
    ping: RiderLocationPing,
) -> RiderLocationAck:
    """Record high-frequency rider GPS ping in Redis only and update active order ETAs."""
    rider_key = str(rider_id)
    cache_key = (id(redis), rider_key)
    now_unix = int(time.time())

    # Verify rider exists once per process/Redis lifecycle without extra RTT on every 5s ping
    if cache_key not in _KNOWN_RIDERS_CACHE:
        is_known = await redis.sismember("riders:known", rider_key)
        if not is_known:
            async with pool.acquire() as conn:
                exists = await conn.fetchval("SELECT 1 FROM riders WHERE id = $1", rider_id)
            if not exists:
                raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")
            await redis.sadd("riders:known", rider_key)
        if len(_KNOWN_RIDERS_CACHE) > 10_000:
            _KNOWN_RIDERS_CACHE.clear()
        _KNOWN_RIDERS_CACHE.add(cache_key)

    loc_mapping = {
        "lat": str(ping.lat),
        "lng": str(ping.lng),
        "updated_at": str(now_unix),
    }
    if ping.speed_kmh is not None:
        loc_mapping["speed_kmh"] = str(ping.speed_kmh)
    if ping.heading is not None:
        loc_mapping["heading"] = str(ping.heading)

    pipe = redis.pipeline(transaction=False)
    pipe.geoadd("riders:geo", (ping.lng, ping.lat, rider_key))
    pipe.zadd("riders:last_seen", {rider_key: now_unix})
    pipe.hset(f"rider:loc:{rider_key}", mapping=loc_mapping)
    pipe.smembers(f"rider:active_orders:{rider_key}")
    results = await pipe.execute()

    active_order_ids: set[str] = results[3] or set()
    updated_count = 0

    for order_id_str in active_order_ids:
        route_key = f"order:route:{order_id_str}"
        route = await redis.hgetall(route_key)
        if not route:
            # Hydrate route cache from Postgres on cache miss
            async with pool.acquire() as conn:
                row = await conn.fetchrow(
                    """
                    SELECT o.status, o.delivery_lat, o.delivery_lng, r.lat AS rest_lat, r.lng AS rest_lng
                    FROM orders o
                    JOIN restaurants r ON r.id = o.restaurant_id
                    WHERE o.id = $1 AND o.assigned_rider_id = $2 AND o.status IN ('READY', 'PICKED_UP')
                    """,
                    uuid.UUID(order_id_str),
                    rider_id,
                )
            if not row:
                await redis.srem(f"rider:active_orders:{rider_key}", order_id_str)
                continue
            route = {
                "status": row["status"],
                "rest_lat": str(row["rest_lat"]),
                "rest_lng": str(row["rest_lng"]),
                "deliv_lat": str(row["delivery_lat"]),
                "deliv_lng": str(row["delivery_lng"]),
            }
            await redis.hset(route_key, mapping=route)
            await redis.expire(route_key, 86400)

        status = route.get("status", "READY")
        if status not in ("READY", "PICKED_UP"):
            await redis.srem(f"rider:active_orders:{rider_key}", order_id_str)
            continue

        eta_sec = estimate_eta_seconds(
            status=status,
            rest_lat=float(route["rest_lat"]),
            rest_lng=float(route["rest_lng"]),
            deliv_lat=float(route["deliv_lat"]),
            deliv_lng=float(route["deliv_lng"]),
            rider_lat=ping.lat,
            rider_lng=ping.lng,
        )
        eta_min = eta_minutes_from_seconds(eta_sec)

        pub_pipe = redis.pipeline(transaction=False)
        pub_pipe.hset(route_key, mapping={"eta_seconds": str(eta_sec or 0)})
        pub_pipe.publish(
            f"order:track:{order_id_str}",
            json.dumps(
                {
                    "event": "RIDER_LOCATION",
                    "order_id": order_id_str,
                    "status": status,
                    "assigned_rider_id": rider_key,
                    "rider_location": {
                        "lat": ping.lat,
                        "lng": ping.lng,
                        "updated_at": now_unix,
                        "speed_kmh": ping.speed_kmh,
                    },
                    "eta_seconds": eta_sec,
                    "eta_minutes": eta_min,
                    "timestamp": now_unix,
                }
            ),
        )
        await pub_pipe.execute()
        updated_count += 1

    return RiderLocationAck(
        rider_id=rider_key,
        lat=ping.lat,
        lng=ping.lng,
        updated_at=now_unix,
        active_orders_updated=updated_count,
    )


async def is_rider_online(redis: aioredis.Redis, rider_id: str, offline_seconds: int) -> bool:
    """Check whether a rider has pinged within the online heartbeat window."""
    score = await redis.zscore("riders:last_seen", rider_id)
    if score is None:
        return False
    return (time.time() - float(score)) <= offline_seconds
