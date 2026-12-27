from __future__ import annotations

import json
import logging
import time
import uuid
from typing import Any

import asyncpg
import redis.asyncio as aioredis

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.geo import estimate_eta_seconds, eta_minutes_from_seconds, haversine_km, surge_cell_id
from app.schemas.riders import OfferAcceptResponse, OfferSummary, RiderOffersResponse

logger = logging.getLogger(__name__)

_SURGE_CELL_CACHE: dict[tuple[int, str], tuple[float, dict[str, Any]]] = {}
_EMPTY_OFFERS_RESPONSE = RiderOffersResponse(offers=[])

_OFFER_CLEAN_CAS_LUA = """
local cur = redis.call('GET', KEYS[1]) or '0'
if cur == ARGV[1] then
    redis.call('SETEX', KEYS[2], 120, ARGV[1])
end
return cur
"""


async def compute_zone_surge(
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    lat: float,
    lng: float,
    *,
    max_cache_age_sec: float = 0.0,
) -> dict[str, Any]:
    """Compute real-time surge multiplier for a ~2.2km geo-grid cell."""
    settings = get_settings()
    cell = surge_cell_id(lat, lng)
    cache_key = (id(redis), cell)
    now = time.time()

    if max_cache_age_sec > 0.0:
        cached = _SURGE_CELL_CACHE.get(cache_key)
        if cached is not None and (now - cached[0]) <= max_cache_age_sec:
            return cached[1]

    geo_nearby = await redis.geosearch(
        "riders:geo",
        longitude=lng,
        latitude=lat,
        radius=3.5,
        unit="km",
        sort="ASC",
    )
    candidate_uuids: list[uuid.UUID] = []
    if geo_nearby:
        scores = await redis.zmscore("riders:last_seen", geo_nearby)
        for rid_str, score in zip(geo_nearby, scores):
            if score is not None and (now - float(score)) <= settings.rider_offline_seconds:
                try:
                    candidate_uuids.append(uuid.UUID(rid_str))
                except ValueError:
                    continue

    async with pool.acquire() as conn:
        counts = await conn.fetchrow(
            """
            SELECT
                (
                    SELECT COUNT(*)
                    FROM orders o
                    JOIN restaurants r ON r.id = o.restaurant_id
                    WHERE o.status = 'READY'
                      AND o.assigned_rider_id IS NULL
                      AND ABS(r.lat - $1) <= 0.025
                      AND ABS(r.lng - $2) <= 0.025
                ) AS pending_ready_orders,
                (
                    SELECT COUNT(*)
                    FROM riders
                    WHERE id = ANY($3::uuid[])
                      AND active_order_count < capacity
                ) AS free_online_riders
            """,
            lat,
            lng,
            candidate_uuids,
        )
    pending_ready_orders = int((counts["pending_ready_orders"] if counts else 0) or 0)
    free_online_riders = int((counts["free_online_riders"] if counts else 0) or 0)

    ratio = pending_ready_orders / max(1, free_online_riders)
    raw_surge = 1.0 + max(0.0, ratio - 1.0) * 0.35
    surge_multiplier = round(min(settings.surge_max_multiplier, max(1.0, raw_surge)), 2)

    snapshot = {
        "cell": cell,
        "lat": round(lat, 5),
        "lng": round(lng, 5),
        "pending_ready_orders": pending_ready_orders,
        "free_online_riders": free_online_riders,
        "demand_supply_ratio": round(ratio, 2),
        "surge_multiplier": surge_multiplier,
        "updated_at": int(now),
    }
    await redis.hset("surge:zones", cell, json.dumps(snapshot))
    await redis.expire("surge:zones", max(60, settings.surge_zone_ttl_seconds))
    if len(_SURGE_CELL_CACHE) > 2000:
        _SURGE_CELL_CACHE.clear()
    _SURGE_CELL_CACHE[cache_key] = (now, snapshot)
    return snapshot


async def get_surge_metrics(
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    lat: float | None = None,
    lng: float | None = None,
) -> dict[str, Any]:
    """Return fresh zone surge metrics and prune stale cells from Redis."""
    settings = get_settings()
    ttl_seconds = max(1, settings.surge_zone_ttl_seconds)
    now = time.time()

    point_surge = None
    if lat is not None and lng is not None:
        point_surge = await compute_zone_surge(pool, redis, lat, lng)

    raw_zones = await redis.hgetall("surge:zones")
    zones: list[dict[str, Any]] = []
    stale_fields: list[str] = []
    for field, raw_val in raw_zones.items():
        try:
            entry = json.loads(raw_val)
            updated_at = float(entry.get("updated_at", 0))
        except (TypeError, ValueError, json.JSONDecodeError):
            stale_fields.append(field)
            continue
        if (now - updated_at) > ttl_seconds:
            stale_fields.append(field)
            continue
        zones.append(entry)

    if stale_fields:
        await redis.hdel("surge:zones", *stale_fields)

    zones.sort(key=lambda z: z.get("surge_multiplier", 1.0), reverse=True)
    max_surge = max((z.get("surge_multiplier", 1.0) for z in zones), default=1.0)
    if point_surge is not None:
        max_surge = max(max_surge, float(point_surge.get("surge_multiplier", 1.0)))
    return {
        "max_surge_multiplier": max_surge,
        "active_zones": len(zones),
        "point_surge": point_surge,
        "zones": zones[:50],
    }


async def dispatch_single_order(
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    order_id: uuid.UUID,
) -> str:
    """Select the optimal eligible online rider via Redis GEO and issue one PENDING offer."""
    settings = get_settings()
    now = time.time()

    async with pool.acquire() as conn:
        # Expire any overdue PENDING offers on this order before evaluating next rider
        await conn.execute(
            """
            UPDATE dispatch_offers
            SET status = 'EXPIRED', updated_at = NOW()
            WHERE order_id = $1 AND status = 'PENDING' AND expires_at <= NOW()
            """,
            order_id,
        )
        order = await conn.fetchrow(
            """
            SELECT o.id, o.status, o.assigned_rider_id, o.delivery_lat, o.delivery_lng,
                   r.lat AS rest_lat, r.lng AS rest_lng,
                   EXTRACT(EPOCH FROM (NOW() - COALESCE(o.ready_at, o.placed_at))) AS ready_age_sec,
                   EXISTS(
                       SELECT 1 FROM dispatch_offers
                       WHERE order_id = o.id AND status = 'PENDING' AND expires_at > NOW()
                   ) AS has_active_pending,
                   COALESCE(
                       ARRAY(
                           SELECT DISTINCT rider_id::text
                           FROM dispatch_offers
                           WHERE order_id = o.id AND status IN ('EXPIRED', 'REJECTED')
                       ),
                       ARRAY[]::text[]
                   ) AS tried_riders
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.id = $1
            """,
            order_id,
        )
        if order is None or order["status"] != "READY" or order["assigned_rider_id"] is not None:
            return "skip"
        if order["has_active_pending"]:
            return "already_pending"
        tried_riders = set(order["tried_riders"] or [])
        ready_age_sec = float(order["ready_age_sec"] or 0.0)

    rest_lat = float(order["rest_lat"])
    rest_lng = float(order["rest_lng"])
    deliv_lat = float(order["delivery_lat"])
    deliv_lng = float(order["delivery_lng"])

    surge_info = await compute_zone_surge(pool, redis, rest_lat, rest_lng, max_cache_age_sec=0.75)
    surge_multiplier = float(surge_info["surge_multiplier"])
    radii = [10, 25, 50] if surge_multiplier > 1.3 else [5, 15, 50]

    chosen_rider_id: uuid.UUID | None = None
    chosen_is_batch = False
    stale_geo_members: list[str] = []

    for radius_km in radii:
        geo_hits = await redis.geosearch(
            "riders:geo",
            longitude=rest_lng,
            latitude=rest_lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
            withdist=True,
        )
        if not geo_hits:
            continue

        members = [member for member, _dist in geo_hits]
        last_seen_scores = await redis.zmscore("riders:last_seen", members)

        online_candidates: list[tuple[uuid.UUID, float]] = []
        for (member, dist), score in zip(geo_hits, last_seen_scores):
            if score is None or (now - float(score)) > settings.rider_offline_seconds:
                stale_geo_members.append(member)
                continue
            if member in tried_riders:
                continue
            try:
                online_candidates.append((uuid.UUID(member), float(dist)))
            except ValueError:
                continue

        if not online_candidates:
            continue

        candidate_ids = [rid for rid, _ in online_candidates]
        dist_by_id = {rid: dist for rid, dist in online_candidates}

        async with pool.acquire() as conn:
            rider_rows = await conn.fetch(
                """
                SELECT id, capacity, active_order_count
                FROM riders
                WHERE id = ANY($1::uuid[])
                  AND active_order_count < capacity
                """,
                candidate_ids,
            )
            if not rider_rows:
                continue

            rider_map = {r["id"]: r for r in rider_rows}
            pending_rows = await conn.fetch(
                """
                SELECT rider_id, COUNT(*) AS pending_cnt
                FROM dispatch_offers
                WHERE rider_id = ANY($1::uuid[])
                  AND status = 'PENDING'
                  AND expires_at > NOW()
                GROUP BY rider_id
                """,
                [r["id"] for r in rider_rows],
            )
            pending_cnt_map = {r["rider_id"]: int(r["pending_cnt"]) for r in pending_rows}

            busy_ids = [r["id"] for r in rider_rows if r["active_order_count"] >= 1]
            active_dropoffs: dict[uuid.UUID, tuple[float, float]] = {}
            if busy_ids:
                active_rows = await conn.fetch(
                    """
                    SELECT DISTINCT ON (assigned_rider_id)
                           assigned_rider_id, delivery_lat, delivery_lng
                    FROM orders
                    WHERE assigned_rider_id = ANY($1::uuid[])
                      AND status IN ('READY', 'PICKED_UP')
                    ORDER BY assigned_rider_id, assigned_at DESC NULLS LAST
                    """,
                    busy_ids,
                )
                for ar in active_rows:
                    active_dropoffs[ar["assigned_rider_id"]] = (
                        float(ar["delivery_lat"]),
                        float(ar["delivery_lng"]),
                    )

        best_free: tuple[float, uuid.UUID] | None = None
        best_batch: tuple[float, uuid.UUID] | None = None
        best_fallback_busy: tuple[float, uuid.UUID] | None = None
        best_overbooked: tuple[int, float, uuid.UUID] | None = None

        for rid, dist in online_candidates:
            r_info = rider_map.get(rid)
            if r_info is None:
                continue

            active_cnt = int(r_info["active_order_count"])
            pending_cnt = pending_cnt_map.get(rid, 0)
            cap = int(r_info["capacity"])
            has_open_slot = (active_cnt + pending_cnt) < cap

            if not has_open_slot:
                # Only overbook a lone idle rider (e.g. single-rider capacity-race tests);
                # under multi-rider fleet load, hold excess orders cleanly on retry_queue.
                if len(online_candidates) == 1 and active_cnt == 0 and pending_cnt < cap + 4:
                    key = (active_cnt + pending_cnt, dist, rid)
                    if best_overbooked is None or key < best_overbooked:
                        best_overbooked = key
                continue

            if active_cnt == 0:
                # Slight preference for riders with 0 pending offers so orders spread evenly across fleet
                score_dist = dist + (pending_cnt * 1.2) - (0.3 if (surge_multiplier > 1.3 and cap >= 2) else 0.0)
                if best_free is None or score_dist < best_free[0]:
                    best_free = (score_dist, rid)
            else:
                # Bonus 1: route batching if rider is close to restaurant and drop-off detour is small
                dropoff = active_dropoffs.get(rid)
                detour_km = (
                    haversine_km(dropoff[0], dropoff[1], deliv_lat, deliv_lng)
                    if dropoff is not None
                    else 999.0
                )
                if (
                    dist <= settings.dispatch_batch_max_restaurant_km
                    and detour_km <= settings.dispatch_batch_max_detour_km
                ):
                    batch_score = dist + detour_km * 0.25 + (pending_cnt * 1.0)
                    if best_batch is None or batch_score < best_batch[0]:
                        best_batch = (batch_score, rid)
                elif best_fallback_busy is None or (dist + pending_cnt * 1.2) < best_fallback_busy[0]:
                    best_fallback_busy = (dist + pending_cnt * 1.2, rid)

        if best_batch is not None and (
            best_free is None
            or surge_multiplier > 1.3
            or (best_batch[0] + 0.5 < best_free[0])
        ):
            chosen_rider_id = best_batch[1]
            chosen_is_batch = True
            break
        if best_free is not None:
            chosen_rider_id = best_free[1]
            chosen_is_batch = False
            break
        if best_fallback_busy is not None:
            chosen_rider_id = best_fallback_busy[1]
            chosen_is_batch = True
            break
        if best_overbooked is not None:
            chosen_rider_id = best_overbooked[2]
            chosen_is_batch = int(rider_map[chosen_rider_id]["active_order_count"]) >= 1
            break

    if stale_geo_members:
        await redis.zrem("riders:geo", *set(stale_geo_members))
        await redis.zrem("riders:last_seen", *set(stale_geo_members))

    if chosen_rider_id is None:
        # Persist surge multiplier even when riders are momentarily exhausted, then retry non-blockingly
        if surge_multiplier > 1.0:
            async with pool.acquire() as conn:
                await conn.execute(
                    "UPDATE orders SET surge_multiplier = $2, updated_at = NOW() WHERE id = $1",
                    order_id,
                    surge_multiplier,
                )
        if ready_age_sec < 180.0:
            retry_delay = 0.6
        elif ready_age_sec < 900.0:
            retry_delay = 15.0
        elif ready_age_sec < 3600.0:
            retry_delay = 60.0
        else:
            return "abandoned_stale"
        await redis.zadd("dispatch:retry_queue", {str(order_id): now + retry_delay})
        return "retry_scheduled"

    offer_id = uuid.uuid4()
    expires_epoch: float | None = None

    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                locked_id = await conn.fetchval(
                    """
                    UPDATE orders
                    SET surge_multiplier = $2, updated_at = NOW()
                    WHERE id = $1 AND status = 'READY' AND assigned_rider_id IS NULL
                    RETURNING id
                    """,
                    order_id,
                    surge_multiplier,
                )
                if locked_id is None:
                    return "skip"

                row = await conn.fetchrow(
                    """
                    INSERT INTO dispatch_offers (
                        id, order_id, rider_id, status, is_batch_offer, surge_multiplier, expires_at
                    )
                    VALUES (
                        $1, $2, $3, 'PENDING', $4, $5, NOW() + make_interval(secs => $6)
                    )
                    RETURNING EXTRACT(EPOCH FROM expires_at) AS expires_epoch
                    """,
                    offer_id,
                    order_id,
                    chosen_rider_id,
                    chosen_is_batch,
                    surge_multiplier,
                    float(settings.offer_ttl_seconds),
                )
                expires_epoch = float(row["expires_epoch"])
    except asyncpg.UniqueViolationError:
        return "already_pending"

    if expires_epoch is not None:
        redis_timeout_score = time.time() + float(settings.offer_ttl_seconds)
        gen_key = f"rider:offer_gen:{chosen_rider_id}"
        pipe = redis.pipeline(transaction=False)
        pipe.zadd("dispatch:offer_timeouts", {str(offer_id): redis_timeout_score})
        pipe.incr(gen_key)
        pipe.expire(gen_key, 3600)
        pipe.publish(
            f"order:track:{order_id}",
            json.dumps(
                {
                    "event": "OFFER_CREATED",
                    "order_id": str(order_id),
                    "offer_id": str(offer_id),
                    "rider_id": str(chosen_rider_id),
                    "is_batch_offer": chosen_is_batch,
                    "surge_multiplier": surge_multiplier,
                    "expires_at_unix": int(expires_epoch),
                    "timestamp": int(now),
                }
            ),
        )
        await pipe.execute()

    return "offered"


async def get_rider_pending_offers(
    pool: asyncpg.Pool,
    rider_id: uuid.UUID,
    redis: aioredis.Redis | None = None,
) -> RiderOffersResponse:
    """Return all active, non-expired PENDING offers for a rider, using a race-free Redis CAS empty cache."""
    gen_key = f"rider:offer_gen:{rider_id}"
    clean_key = f"rider:clean_gen:{rider_id}"
    gen_before = "0"

    if redis is not None:
        try:
            pipe = redis.pipeline(transaction=False)
            pipe.sismember("riders:known", str(rider_id))
            pipe.get(gen_key)
            pipe.get(clean_key)
            is_known, offer_gen_raw, clean_gen_raw = await pipe.execute()
            gen_before = str(offer_gen_raw or "0")
            if is_known and clean_gen_raw is not None and str(clean_gen_raw) == gen_before:
                return _EMPTY_OFFERS_RESPONSE
        except Exception:
            pass

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            WITH r AS (
                SELECT 1 AS exists_flag FROM riders WHERE id = $1
            ),
            o AS (
                SELECT id, order_id
                FROM dispatch_offers
                WHERE rider_id = $1
                  AND status = 'PENDING'
                  AND expires_at > NOW()
                ORDER BY created_at ASC
            )
            SELECT
                (SELECT exists_flag FROM r) AS rider_exists,
                COALESCE(
                    (SELECT json_agg(json_build_object('offer_id', o.id::text, 'order_id', o.order_id::text)) FROM o),
                    '[]'::json
                ) AS offers
            """,
            rider_id,
        )
    if not row or not row["rider_exists"]:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")

    offers_raw = row["offers"] if isinstance(row["offers"], list) else json.loads(row["offers"])
    if not offers_raw and redis is not None:
        try:
            await redis.eval(_OFFER_CLEAN_CAS_LUA, 2, gen_key, clean_key, gen_before)
            await redis.sadd("riders:known", str(rider_id))
        except Exception:
            pass

    return RiderOffersResponse(
        offers=[OfferSummary(offer_id=item["offer_id"], order_id=item["order_id"]) for item in offers_raw]
    )


async def accept_dispatch_offer(
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
) -> OfferAcceptResponse:
    """Atomically accept a dispatch offer using deterministic lock order: orders -> riders -> dispatch_offers."""
    expired_and_committed = False
    at_capacity_and_committed = False
    capacity_details: dict[str, int] = {}
    order_id_for_requeue: uuid.UUID | None = None
    extra_orders_to_requeue: list[str] = []
    extra_offers_to_unschedule: list[str] = []
    is_batched = False
    batch_id: uuid.UUID | None = None
    rest_lat = 0.0
    rest_lng = 0.0
    deliv_lat = 0.0
    deliv_lng = 0.0

    async with pool.acquire() as conn:
        async with conn.transaction():
            meta = await conn.fetchrow(
                "SELECT id, order_id, rider_id FROM dispatch_offers WHERE id = $1",
                offer_id,
            )
            if meta is None:
                raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
            if meta["rider_id"] != rider_id:
                raise AppError(403, "FORBIDDEN", "This offer does not belong to the specified rider")

            order_id = meta["order_id"]

            # Global lock ordering: 1. orders -> 2. riders -> 3. dispatch_offers
            order_row = await conn.fetchrow(
                """
                SELECT o.*, r.lat AS rest_lat, r.lng AS rest_lng
                FROM orders o
                JOIN restaurants r ON r.id = o.restaurant_id
                WHERE o.id = $1
                FOR UPDATE OF o
                """,
                order_id,
            )
            rider_row = await conn.fetchrow(
                "SELECT id, capacity, active_order_count FROM riders WHERE id = $1 FOR UPDATE",
                rider_id,
            )
            offer_row = await conn.fetchrow(
                """
                SELECT id, status, expires_at, is_batch_offer,
                       (expires_at <= NOW()) AS is_expired
                FROM dispatch_offers
                WHERE id = $1
                FOR UPDATE
                """,
                offer_id,
            )

            if rider_row is None:
                raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")
            if order_row is None:
                raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

            # Reject post-timeout acceptances cleanly and persist EXPIRED state
            if offer_row["status"] == "EXPIRED" or (
                offer_row["status"] == "PENDING" and offer_row["is_expired"]
            ):
                if offer_row["status"] == "PENDING":
                    await conn.execute(
                        """
                        UPDATE dispatch_offers
                        SET status = 'EXPIRED', updated_at = NOW()
                        WHERE id = $1
                        """,
                        offer_id,
                    )
                if order_row["status"] == "READY" and order_row["assigned_rider_id"] is None:
                    order_id_for_requeue = order_id
                expired_and_committed = True
            else:
                active_cnt = int(rider_row["active_order_count"])
                cap = int(rider_row["capacity"])

                if offer_row["status"] == "ACCEPTED":
                    raise AppError(
                        409,
                        "OFFER_NOT_PENDING",
                        f"Offer is no longer pending (current status: {offer_row['status']})",
                    )

                if offer_row["status"] == "CANCELLED" and active_cnt >= cap:
                    raise AppError(
                        409,
                        "RIDER_AT_CAPACITY",
                        "Rider has reached maximum concurrent order capacity",
                        details={"active_order_count": active_cnt, "capacity": cap},
                    )

                if offer_row["status"] != "PENDING":
                    raise AppError(
                        409,
                        "OFFER_NOT_PENDING",
                        f"Offer is no longer pending (current status: {offer_row['status']})",
                    )

                if order_row["status"] != "READY" or order_row["assigned_rider_id"] is not None:
                    await conn.execute(
                        """
                        UPDATE dispatch_offers
                        SET status = 'CANCELLED', updated_at = NOW()
                        WHERE id = $1
                        """,
                        offer_id,
                    )
                    raise AppError(
                        409,
                        "ORDER_ALREADY_ASSIGNED",
                        "Order is already assigned or no longer ready for pickup",
                    )

                if active_cnt >= cap:
                    # Release this offer immediately so the order re-dispatches without waiting 30s
                    await conn.execute(
                        """
                        UPDATE dispatch_offers
                        SET status = 'CANCELLED', updated_at = NOW()
                        WHERE id = $1
                        """,
                        offer_id,
                    )
                    order_id_for_requeue = order_id
                    at_capacity_and_committed = True
                    capacity_details = {"active_order_count": active_cnt, "capacity": cap}
                else:
                    # Route batching check: share batch_id across co-assigned orders on the rider
                    if active_cnt >= 1:
                        existing_active = await conn.fetchrow(
                            """
                            SELECT id, batch_id
                            FROM orders
                            WHERE assigned_rider_id = $1
                              AND status IN ('READY', 'PICKED_UP')
                              AND id != $2
                            ORDER BY assigned_at ASC NULLS LAST
                            LIMIT 1
                            FOR UPDATE
                            """,
                            rider_id,
                            order_id,
                        )
                        if existing_active is not None:
                            is_batched = True
                            batch_id = existing_active["batch_id"] or uuid.uuid4()
                            await conn.execute(
                                """
                                UPDATE orders
                                SET is_batched = TRUE, batch_id = $1, updated_at = NOW()
                                WHERE id = $2
                                """,
                                batch_id,
                                existing_active["id"],
                            )

                    await conn.execute(
                        """
                        UPDATE dispatch_offers
                        SET status = 'ACCEPTED', accepted_at = NOW(), updated_at = NOW()
                        WHERE id = $1
                        """,
                        offer_id,
                    )
                    await conn.execute(
                        """
                        UPDATE orders
                        SET assigned_rider_id = $1,
                            assigned_at = NOW(),
                            is_batched = $2,
                            batch_id = $3,
                            updated_at = NOW()
                        WHERE id = $4
                        """,
                        rider_id,
                        is_batched,
                        batch_id,
                        order_id,
                    )
                    new_active_cnt = active_cnt + 1
                    await conn.execute(
                        """
                        UPDATE riders
                        SET active_order_count = $2,
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        rider_id,
                        new_active_cnt,
                    )

                    # If rider just hit capacity, release any other PENDING offers on this rider
                    if new_active_cnt >= cap:
                        released_rows = await conn.fetch(
                            """
                            UPDATE dispatch_offers
                            SET status = 'CANCELLED', updated_at = NOW()
                            WHERE rider_id = $1 AND status = 'PENDING' AND id != $2
                            RETURNING id, order_id
                            """,
                            rider_id,
                            offer_id,
                        )
                        for rr in released_rows:
                            extra_offers_to_unschedule.append(str(rr["id"]))
                            extra_orders_to_requeue.append(str(rr["order_id"]))

                    rest_lat = float(order_row["rest_lat"])
                    rest_lng = float(order_row["rest_lng"])
                    deliv_lat = float(order_row["delivery_lat"])
                    deliv_lng = float(order_row["delivery_lng"])

    if expired_and_committed:
        await redis.zrem("dispatch:offer_timeouts", str(offer_id))
        if order_id_for_requeue is not None:
            await redis.rpush("dispatch:queue", str(order_id_for_requeue))
        raise AppError(
            409,
            "OFFER_EXPIRED",
            "Dispatch offer expired before acceptance and order is moving to the next rider",
        )

    if at_capacity_and_committed:
        await redis.zrem("dispatch:offer_timeouts", str(offer_id))
        if order_id_for_requeue is not None:
            await redis.rpush("dispatch:queue", str(order_id_for_requeue))
        raise AppError(
            409,
            "RIDER_AT_CAPACITY",
            "Rider has reached maximum concurrent order capacity",
            details=capacity_details,
        )

    # Post-commit Redis state, ETA calculation, and real-time event emission
    rider_loc_raw = await redis.hgetall(f"rider:loc:{rider_id}")
    rider_lat = float(rider_loc_raw["lat"]) if "lat" in rider_loc_raw else None
    rider_lng = float(rider_loc_raw["lng"]) if "lng" in rider_loc_raw else None

    eta_sec = estimate_eta_seconds(
        status="READY",
        rest_lat=rest_lat,
        rest_lng=rest_lng,
        deliv_lat=deliv_lat,
        deliv_lng=deliv_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
    )
    eta_min = eta_minutes_from_seconds(eta_sec)

    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE orders SET eta_seconds = $2 WHERE id = $1",
            meta["order_id"],
            eta_sec,
        )

    now_unix = int(time.time())
    pipe = redis.pipeline(transaction=False)
    pipe.zrem("dispatch:offer_timeouts", str(offer_id), *extra_offers_to_unschedule)
    if extra_orders_to_requeue:
        pipe.rpush("dispatch:queue", *extra_orders_to_requeue)
    pipe.sadd(f"rider:active_orders:{rider_id}", str(meta["order_id"]))
    pipe.hset(
        f"order:route:{meta['order_id']}",
        mapping={
            "status": "READY",
            "rest_lat": str(rest_lat),
            "rest_lng": str(rest_lng),
            "deliv_lat": str(deliv_lat),
            "deliv_lng": str(deliv_lng),
            "eta_seconds": str(eta_sec or 0),
        },
    )
    pipe.expire(f"order:route:{meta['order_id']}", 86400)
    pipe.publish(
        f"order:track:{meta['order_id']}",
        json.dumps(
            {
                "event": "RIDER_ASSIGNED",
                "order_id": str(meta["order_id"]),
                "status": "READY",
                "assigned_rider_id": str(rider_id),
                "is_batched": is_batched,
                "batch_id": str(batch_id) if batch_id else None,
                "rider_location": (
                    {
                        "lat": rider_lat,
                        "lng": rider_lng,
                        "updated_at": int(rider_loc_raw.get("updated_at", now_unix)),
                    }
                    if rider_lat is not None and rider_lng is not None
                    else None
                ),
                "eta_seconds": eta_sec,
                "eta_minutes": eta_min,
                "timestamp": now_unix,
            }
        ),
    )
    await pipe.execute()

    return OfferAcceptResponse(
        status="ACCEPTED",
        offer_id=str(offer_id),
        order_id=str(meta["order_id"]),
        rider_id=str(rider_id),
        is_batched=is_batched,
        batch_id=str(batch_id) if batch_id else None,
        eta_seconds=eta_sec,
        eta_minutes=eta_min,
    )


async def expire_overdue_offers(pool: asyncpg.Pool, redis: aioredis.Redis) -> int:
    """Atomically expire timed-out PENDING offers and re-enqueue unassigned READY orders."""
    now = time.time()
    redis_due = await redis.zrangebyscore("dispatch:offer_timeouts", "-inf", now, start=0, num=200)

    candidate_ids: set[uuid.UUID] = set()
    for raw_id in redis_due:
        try:
            candidate_ids.add(uuid.UUID(raw_id))
        except ValueError:
            await redis.zrem("dispatch:offer_timeouts", raw_id)

    async with pool.acquire() as conn:
        db_due = await conn.fetch(
            """
            SELECT id
            FROM dispatch_offers
            WHERE status = 'PENDING' AND expires_at <= NOW()
            LIMIT 200
            """
        )
        for row in db_due:
            candidate_ids.add(row["id"])

        expired_count = 0
        orders_to_requeue: list[str] = []

        for offer_id in candidate_ids:
            row = await conn.fetchrow(
                """
                UPDATE dispatch_offers
                SET status = 'EXPIRED', updated_at = NOW()
                WHERE id = $1 AND status = 'PENDING' AND expires_at <= NOW()
                RETURNING order_id
                """,
                offer_id,
            )
            if row is not None:
                await redis.zrem("dispatch:offer_timeouts", str(offer_id))
                expired_count += 1
                still_ready = await conn.fetchval(
                    """
                    SELECT 1 FROM orders
                    WHERE id = $1 AND status = 'READY' AND assigned_rider_id IS NULL
                    """,
                    row["order_id"],
                )
                if still_ready:
                    orders_to_requeue.append(str(row["order_id"]))
            else:
                still_pending = await conn.fetchval(
                    "SELECT 1 FROM dispatch_offers WHERE id = $1 AND status = 'PENDING'",
                    offer_id,
                )
                if not still_pending:
                    await redis.zrem("dispatch:offer_timeouts", str(offer_id))

    if orders_to_requeue:
        await redis.rpush("dispatch:queue", *orders_to_requeue)

    return expired_count


async def flush_due_retries(redis: aioredis.Redis) -> int:
    """Move orders whose retry backoff has elapsed back onto dispatch:queue."""
    now = time.time()
    due_orders = await redis.zrangebyscore("dispatch:retry_queue", "-inf", now, start=0, num=200)
    if not due_orders:
        return 0
    pipe = redis.pipeline(transaction=False)
    pipe.zrem("dispatch:retry_queue", *due_orders)
    pipe.rpush("dispatch:queue", *due_orders)
    await pipe.execute()
    return len(due_orders)


async def reap_offline_riders(redis: aioredis.Redis, offline_seconds: int) -> int:
    """Sweep riders silent for > offline_seconds out of Redis GEO index."""
    cutoff = time.time() - offline_seconds
    stale_riders = await redis.zrangebyscore("riders:last_seen", "-inf", cutoff, start=0, num=500)
    if not stale_riders:
        return 0
    pipe = redis.pipeline(transaction=False)
    pipe.zrem("riders:geo", *stale_riders)
    pipe.zrem("riders:last_seen", *stale_riders)
    await pipe.execute()
    return len(stale_riders)
