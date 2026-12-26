from __future__ import annotations

import math
import random
import time
import uuid

import asyncpg
import redis.asyncio as aioredis

from app.core.config import get_settings
from app.core.security import create_access_token, get_eval_placeholder_hash
from app.schemas.eval import EvalActorOut, EvalActorsRequest, EvalActorsResponse, EvalRiderOut


def _jitter_coords(base_lat: float, base_lng: float, min_km: float, max_km: float) -> tuple[float, float]:
    """Generate realistic coordinates within [min_km, max_km] around a base point."""
    dist_km = random.uniform(min_km, max_km)
    bearing = random.uniform(0.0, 2.0 * math.pi)
    d_lat = (dist_km * math.cos(bearing)) / 111.0
    cos_lat = max(0.2, math.cos(math.radians(base_lat)))
    d_lng = (dist_km * math.sin(bearing)) / (111.32 * cos_lat)
    lat = max(-89.9, min(89.9, round(base_lat + d_lat, 6)))
    lng = max(-179.9, min(179.9, round(base_lng + d_lng, 6)))
    return lat, lng


async def seed_eval_actors(
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    req: EvalActorsRequest,
) -> EvalActorsResponse:
    """Bulk-seed riders, restaurants, and customers with JWTs and active Redis GEO coordinates."""
    settings = get_settings()
    run_tag = uuid.uuid4().hex[:8]
    pw_hash = get_eval_placeholder_hash()
    now_unix = int(time.time())

    user_rows: list[tuple] = []
    restaurant_rows: list[tuple] = []
    rider_rows: list[tuple] = []

    riders_out: list[EvalRiderOut] = []
    restaurants_out: list[EvalActorOut] = []
    customers_out: list[EvalActorOut] = []
    rider_geo_points: list[tuple[uuid.UUID, float, float]] = []

    for idx in range(req.riders):
        rid = uuid.uuid4()
        email = f"eval.rider.{run_tag}.{idx}@tomato.live"
        name = f"Eval Rider {run_tag}-{idx}"
        user_rows.append((rid, email, name, "rider", pw_hash))
        rider_rows.append((rid, name, req.rider_capacity, 0))
        lat, lng = _jitter_coords(req.near.lat, req.near.lng, 0.25, 1.8)
        rider_geo_points.append((rid, lat, lng))
        token = create_access_token(
            user_id=str(rid),
            role="rider",
            email=email,
            secret=settings.jwt_secret,
            algorithm=settings.jwt_algorithm,
            expire_minutes=settings.jwt_expire_minutes,
        )
        riders_out.append(EvalRiderOut(id=str(rid), token=token, capacity=req.rider_capacity))

    for idx in range(req.restaurants):
        rest_id = uuid.uuid4()
        email = f"eval.rest.{run_tag}.{idx}@tomato.live"
        name = f"Eval Kitchen {run_tag}-{idx}"
        lat, lng = _jitter_coords(req.near.lat, req.near.lng, 0.05, 0.6)
        user_rows.append((rest_id, email, name, "restaurant", pw_hash))
        restaurant_rows.append((rest_id, name, lat, lng))
        token = create_access_token(
            user_id=str(rest_id),
            role="restaurant",
            email=email,
            secret=settings.jwt_secret,
            algorithm=settings.jwt_algorithm,
            expire_minutes=settings.jwt_expire_minutes,
        )
        restaurants_out.append(EvalActorOut(id=str(rest_id), token=token))

    for idx in range(req.customers):
        cust_id = uuid.uuid4()
        email = f"eval.cust.{run_tag}.{idx}@tomato.live"
        name = f"Eval Customer {run_tag}-{idx}"
        user_rows.append((cust_id, email, name, "customer", pw_hash))
        token = create_access_token(
            user_id=str(cust_id),
            role="customer",
            email=email,
            secret=settings.jwt_secret,
            algorithm=settings.jwt_algorithm,
            expire_minutes=settings.jwt_expire_minutes,
        )
        customers_out.append(EvalActorOut(id=str(cust_id), token=token))

    async with pool.acquire() as conn:
        async with conn.transaction():
            if user_rows:
                await conn.executemany(
                    """
                    INSERT INTO users (id, email, name, role, password_hash)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    user_rows,
                )
            if restaurant_rows:
                await conn.executemany(
                    """
                    INSERT INTO restaurants (id, name, lat, lng)
                    VALUES ($1, $2, $3, $4)
                    """,
                    restaurant_rows,
                )
            if rider_rows:
                await conn.executemany(
                    """
                    INSERT INTO riders (id, name, capacity, active_order_count)
                    VALUES ($1, $2, $3, $4)
                    """,
                    rider_rows,
                )

    if rider_geo_points:
        pipe = redis.pipeline(transaction=False)
        geo_args: list[object] = []
        last_seen_map: dict[str, int] = {}
        for rid, lat, lng in rider_geo_points:
            rid_str = str(rid)
            geo_args.extend([lng, lat, rid_str])
            last_seen_map[rid_str] = now_unix
            pipe.hset(
                f"rider:loc:{rid_str}",
                mapping={
                    "lat": str(lat),
                    "lng": str(lng),
                    "updated_at": str(now_unix),
                    "speed_kmh": "18.0",
                },
            )
        pipe.geoadd("riders:geo", geo_args)
        pipe.zadd("riders:last_seen", last_seen_map)
        pipe.sadd("riders:known", *[str(rid) for rid, _, _ in rider_geo_points])
        await pipe.execute()

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
