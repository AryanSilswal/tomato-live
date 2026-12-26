from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections.abc import Mapping
from typing import Any

import asyncpg
import redis.asyncio as aioredis

from app.core.errors import AppError
from app.core.geo import estimate_eta_seconds, eta_minutes_from_seconds
from app.schemas.orders import CreateOrderRequest, OrderStatusTransitionRequest
from app.services.auth_service import CurrentUser

ALLOWED_TRANSITIONS: set[tuple[str, str]] = {
    ("PLACED", "ACCEPTED"),
    ("PLACED", "CANCELLED"),
    ("ACCEPTED", "CANCELLED"),
    ("ACCEPTED", "READY"),
    ("READY", "PICKED_UP"),
    ("PICKED_UP", "DELIVERED"),
}


def serialize_order_row(
    row: Mapping[str, Any],
    *,
    rider_location: dict[str, Any] | None = None,
    eta_override: int | None = None,
) -> dict[str, Any]:
    """Convert an order + restaurant record into the canonical Order JSON dictionary."""
    eta_sec = eta_override if eta_override is not None else row["eta_seconds"]
    if row["status"] == "DELIVERED":
        eta_sec = 0
    elif row["status"] == "CANCELLED":
        eta_sec = None

    return {
        "id": str(row["id"]),
        "status": row["status"],
        "payment_status": row["payment_status"],
        "total": float(row["total"]),
        "customer_id": str(row["customer_id"]),
        "restaurant_id": str(row["restaurant_id"]),
        "assigned_rider_id": str(row["assigned_rider_id"]) if row["assigned_rider_id"] else None,
        "items": row["items"] if isinstance(row["items"], list) else list(row["items"] or []),
        "delivery_location": {
            "lat": float(row["delivery_lat"]),
            "lng": float(row["delivery_lng"]),
        },
        "restaurant_location": {
            "lat": float(row["rest_lat"]),
            "lng": float(row["rest_lng"]),
        },
        "rider_location": rider_location,
        "eta_seconds": eta_sec,
        "eta_minutes": eta_minutes_from_seconds(eta_sec),
        "is_batched": bool(row["is_batched"]),
        "batch_id": str(row["batch_id"]) if row["batch_id"] else None,
        "surge_multiplier": float(row["surge_multiplier"]),
        "cancellation_reason": row["cancellation_reason"],
        "placed_at": row["placed_at"].isoformat() if row["placed_at"] else None,
        "paid_at": row["paid_at"].isoformat() if row["paid_at"] else None,
        "accepted_at": row["accepted_at"].isoformat() if row["accepted_at"] else None,
        "ready_at": row["ready_at"].isoformat() if row["ready_at"] else None,
        "assigned_at": row["assigned_at"].isoformat() if row["assigned_at"] else None,
        "picked_up_at": row["picked_up_at"].isoformat() if row["picked_up_at"] else None,
        "delivered_at": row["delivered_at"].isoformat() if row["delivered_at"] else None,
        "cancelled_at": row["cancelled_at"].isoformat() if row["cancelled_at"] else None,
        "updated_at": row["updated_at"].isoformat() if row["updated_at"] else None,
    }


async def _fetch_live_rider_and_eta(
    redis: aioredis.Redis,
    row: asyncpg.Record,
) -> tuple[dict[str, Any] | None, int | None]:
    rider_location: dict[str, Any] | None = None
    eta_sec: int | None = row["eta_seconds"]
    order_id_str = str(row["id"])

    route_cache = await redis.hgetall(f"order:route:{order_id_str}")
    if route_cache and route_cache.get("eta_seconds") is not None and row["status"] in ("READY", "PICKED_UP"):
        try:
            eta_sec = int(route_cache["eta_seconds"])
        except ValueError:
            pass

    if row["assigned_rider_id"]:
        rider_str = str(row["assigned_rider_id"])
        loc = await redis.hgetall(f"rider:loc:{rider_str}")
        if loc and "lat" in loc and "lng" in loc:
            rider_lat = float(loc["lat"])
            rider_lng = float(loc["lng"])
            rider_location = {
                "lat": rider_lat,
                "lng": rider_lng,
                "updated_at": int(loc["updated_at"]) if loc.get("updated_at") else None,
                "speed_kmh": float(loc["speed_kmh"]) if loc.get("speed_kmh") else None,
            }
            if row["status"] in ("READY", "PICKED_UP"):
                eta_sec = estimate_eta_seconds(
                    status=row["status"],
                    rest_lat=float(row["rest_lat"]),
                    rest_lng=float(row["rest_lng"]),
                    deliv_lat=float(row["delivery_lat"]),
                    deliv_lng=float(row["delivery_lng"]),
                    rider_lat=rider_lat,
                    rider_lng=rider_lng,
                )

    return rider_location, eta_sec


async def create_order(
    *,
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    current_user: CurrentUser,
    req: CreateOrderRequest,
    idempotency_key: str | None,
) -> tuple[int, dict[str, Any]]:
    """Create an order with concurrency-safe PostgreSQL idempotency."""
    if idempotency_key is not None:
        idempotency_key = idempotency_key.strip()
        if not idempotency_key:
            raise AppError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key header cannot be blank")

    customer_id = req.customer_id if (current_user.role == "admin" and req.customer_id) else current_user.id
    canonical_body = json.dumps(req.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    request_hash = hashlib.sha256(canonical_body.encode("utf-8")).hexdigest()

    async with pool.acquire() as conn:
        async with conn.transaction():
            if idempotency_key is not None:
                await conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        idempotency_key, customer_id, request_hash, status_code, response_json
                    )
                    VALUES ($1, $2, $3, 0, NULL)
                    ON CONFLICT (idempotency_key, customer_id) DO NOTHING
                    """,
                    idempotency_key,
                    customer_id,
                    request_hash,
                )
                idem_row = await conn.fetchrow(
                    """
                    SELECT request_hash, status_code, response_json
                    FROM idempotency_keys
                    WHERE idempotency_key = $1 AND customer_id = $2
                    FOR UPDATE
                    """,
                    idempotency_key,
                    customer_id,
                )
                if idem_row and idem_row["response_json"] is not None:
                    if idem_row["request_hash"] != request_hash:
                        raise AppError(
                            409,
                            "IDEMPOTENCY_KEY_CONFLICT",
                            "Idempotency-Key was already used with a different request payload",
                        )
                    return int(idem_row["status_code"]), idem_row["response_json"]

            rest_row = await conn.fetchrow(
                "SELECT id, lat, lng FROM restaurants WHERE id = $1",
                req.restaurant_id,
            )
            if rest_row is None:
                raise AppError(404, "RESTAURANT_NOT_FOUND", f"Restaurant '{req.restaurant_id}' not found")

            if customer_id != current_user.id:
                cust_exists = await conn.fetchval("SELECT 1 FROM users WHERE id = $1", customer_id)
                if not cust_exists:
                    raise AppError(404, "CUSTOMER_NOT_FOUND", f"Customer '{customer_id}' not found")

            items, total = req.resolved_items_and_total()
            deliv_lat, deliv_lng = req.resolved_delivery_location(
                float(rest_row["lat"]),
                float(rest_row["lng"]),
            )
            eta_seconds = estimate_eta_seconds(
                status="PLACED",
                rest_lat=float(rest_row["lat"]),
                rest_lng=float(rest_row["lng"]),
                deliv_lat=deliv_lat,
                deliv_lng=deliv_lng,
            )
            order_id = uuid.uuid4()

            inserted_row = await conn.fetchrow(
                """
                INSERT INTO orders (
                    id, customer_id, restaurant_id, status, payment_status,
                    items, total, delivery_lat, delivery_lng, eta_seconds
                )
                VALUES ($1, $2, $3, 'PLACED', 'PENDING', $4, $5, $6, $7, $8)
                RETURNING *
                """,
                order_id,
                customer_id,
                req.restaurant_id,
                items,
                total,
                deliv_lat,
                deliv_lng,
                eta_seconds,
            )
            full_row = {
                **dict(inserted_row),
                "rest_lat": rest_row["lat"],
                "rest_lng": rest_row["lng"],
            }
            order_dict = serialize_order_row(full_row)

            if idempotency_key is not None:
                await conn.execute(
                    """
                    UPDATE idempotency_keys
                    SET status_code = 201, response_json = $1
                    WHERE idempotency_key = $2 AND customer_id = $3
                    """,
                    order_dict,
                    idempotency_key,
                    customer_id,
                )

    pipe = redis.pipeline(transaction=False)
    pipe.hset(
        f"order:route:{order_id}",
        mapping={
            "status": "PLACED",
            "rest_lat": str(rest_row["lat"]),
            "rest_lng": str(rest_row["lng"]),
            "deliv_lat": str(deliv_lat),
            "deliv_lng": str(deliv_lng),
            "eta_seconds": str(eta_seconds or 0),
        },
    )
    pipe.expire(f"order:route:{order_id}", 86400)
    await pipe.execute()
    return 201, order_dict


async def get_order_details(
    *,
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    current_user: CurrentUser,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    """Retrieve order details enriched with live Redis rider location and ETA."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT o.*, r.lat AS rest_lat, r.lng AS rest_lng
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.id = $1
            """,
            order_id,
        )
    if row is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    if current_user.role != "admin" and current_user.id not in (
        row["customer_id"],
        row["restaurant_id"],
        row["assigned_rider_id"],
    ):
        raise AppError(403, "FORBIDDEN", "You do not have permission to view this order")

    rider_loc, live_eta = await _fetch_live_rider_and_eta(redis, row)
    return serialize_order_row(row, rider_location=rider_loc, eta_override=live_eta)


async def transition_order_status(
    *,
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    current_user: CurrentUser,
    order_id: uuid.UUID,
    req: OrderStatusTransitionRequest,
) -> dict[str, Any]:
    """Advance order through legal lifecycle transitions inside a row-locked transaction."""
    target = req.status
    assigned_rider_id: uuid.UUID | None = None

    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """
                SELECT o.*, r.lat AS rest_lat, r.lng AS rest_lng
                FROM orders o
                JOIN restaurants r ON r.id = o.restaurant_id
                WHERE o.id = $1
                FOR UPDATE OF o
                """,
                order_id,
            )
            if row is None:
                raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

            current = row["status"]
            assigned_rider_id = row["assigned_rider_id"]

            # Reject completely unrelated actors unless it's an unassigned pickup attempt by a rider
            is_actor_on_order = current_user.role == "admin" or current_user.id in (
                row["customer_id"],
                row["restaurant_id"],
                assigned_rider_id,
            )
            is_unassigned_rider_pickup = (
                target == "PICKED_UP"
                and current_user.role == "rider"
                and assigned_rider_id is None
            )
            if not is_actor_on_order and not is_unassigned_rider_pickup:
                raise AppError(403, "FORBIDDEN", "You do not have permission to update this order")

            # Reject customers trying any fulfillment status and riders trying restaurant/cancel statuses
            if current_user.role == "customer" and target != "CANCELLED":
                raise AppError(403, "FORBIDDEN", f"Customers cannot transition orders to '{target}'")
            if current_user.role == "rider" and target in ("ACCEPTED", "READY", "CANCELLED"):
                raise AppError(403, "FORBIDDEN", f"Riders cannot transition orders to '{target}'")

            if (current, target) not in ALLOWED_TRANSITIONS:
                raise AppError(
                    409,
                    "ILLEGAL_STATE_TRANSITION",
                    f"Cannot transition order from '{current}' to '{target}'",
                    details={"current_status": current, "target_status": target},
                )

            updated_order_row = None

            if target == "ACCEPTED":
                if current_user.role != "admin" and current_user.id != row["restaurant_id"]:
                    raise AppError(403, "FORBIDDEN", "Only the restaurant or admin can accept this order")
                if row["payment_status"] != "PAID":
                    raise AppError(
                        409,
                        "PAYMENT_REQUIRED",
                        "Order cannot be accepted before payment succeeds",
                        details={"payment_status": row["payment_status"]},
                    )
                updated_order_row = await conn.fetchrow(
                    """
                    UPDATE orders
                    SET status = 'ACCEPTED', accepted_at = NOW(), updated_at = NOW()
                    WHERE id = $1
                    RETURNING *
                    """,
                    order_id,
                )

            elif target == "CANCELLED":
                if current == "PLACED":
                    if current_user.role != "admin" and current_user.id not in (
                        row["customer_id"],
                        row["restaurant_id"],
                    ):
                        raise AppError(403, "FORBIDDEN", "Only customer owner, restaurant, or admin can cancel")
                elif current == "ACCEPTED":
                    if current_user.role != "admin" and current_user.id != row["restaurant_id"]:
                        raise AppError(403, "FORBIDDEN", "Only the restaurant or admin can cancel after acceptance")

                updated_order_row = await conn.fetchrow(
                    """
                    UPDATE orders
                    SET status = 'CANCELLED',
                        cancelled_at = NOW(),
                        cancellation_reason = $2,
                        eta_seconds = NULL,
                        updated_at = NOW()
                    WHERE id = $1
                    RETURNING *
                    """,
                    order_id,
                    req.reason,
                )
                await conn.execute(
                    """
                    UPDATE dispatch_offers
                    SET status = 'CANCELLED', updated_at = NOW()
                    WHERE order_id = $1 AND status = 'PENDING'
                    """,
                    order_id,
                )

            elif target == "READY":
                if current_user.role != "admin" and current_user.id != row["restaurant_id"]:
                    raise AppError(403, "FORBIDDEN", "Only the restaurant or admin can mark order READY")
                updated_order_row = await conn.fetchrow(
                    """
                    UPDATE orders
                    SET status = 'READY', ready_at = NOW(), updated_at = NOW()
                    WHERE id = $1
                    RETURNING *
                    """,
                    order_id,
                )

            elif target == "PICKED_UP":
                if assigned_rider_id is None:
                    raise AppError(
                        409,
                        "RIDER_NOT_ASSIGNED",
                        "Order cannot be marked PICKED_UP before a rider is assigned",
                    )
                if current_user.role != "admin" and current_user.id != assigned_rider_id:
                    raise AppError(403, "FORBIDDEN", "Only the assigned rider or admin can mark PICKED_UP")

                updated_order_row = await conn.fetchrow(
                    """
                    UPDATE orders
                    SET status = 'PICKED_UP', picked_up_at = NOW(), updated_at = NOW()
                    WHERE id = $1
                    RETURNING *
                    """,
                    order_id,
                )

            elif target == "DELIVERED":
                if assigned_rider_id is None:
                    raise AppError(409, "RIDER_NOT_ASSIGNED", "Cannot mark unassigned order as DELIVERED")
                if current_user.role != "admin" and current_user.id != assigned_rider_id:
                    raise AppError(403, "FORBIDDEN", "Only the assigned rider or admin can mark DELIVERED")

                # Lock order (already locked above) -> lock rider (global lock ordering: orders -> riders)
                await conn.fetchrow("SELECT id FROM riders WHERE id = $1 FOR UPDATE", assigned_rider_id)
                updated_order_row = await conn.fetchrow(
                    """
                    UPDATE orders
                    SET status = 'DELIVERED',
                        delivered_at = NOW(),
                        eta_seconds = 0,
                        updated_at = NOW()
                    WHERE id = $1
                    RETURNING *
                    """,
                    order_id,
                )
                await conn.execute(
                    """
                    UPDATE riders
                    SET active_order_count = GREATEST(0, active_order_count - 1),
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    assigned_rider_id,
                )

            updated_row = {
                **dict(updated_order_row),
                "rest_lat": row["rest_lat"],
                "rest_lng": row["rest_lng"],
            }

    rider_loc, live_eta = await _fetch_live_rider_and_eta(redis, updated_row)
    order_dict = serialize_order_row(updated_row, rider_location=rider_loc, eta_override=live_eta)

    # Post-commit Redis updates & async dispatch queue trigger
    route_key = f"order:route:{order_id}"
    pipe = redis.pipeline(transaction=False)
    pipe.hset(
        route_key,
        mapping={
            "status": target,
            "rest_lat": str(updated_row["rest_lat"]),
            "rest_lng": str(updated_row["rest_lng"]),
            "deliv_lat": str(updated_row["delivery_lat"]),
            "deliv_lng": str(updated_row["delivery_lng"]),
            "eta_seconds": str(order_dict["eta_seconds"] or 0),
        },
    )
    pipe.expire(route_key, 86400)

    if target == "READY":
        # Async dispatch: NEVER run matching inside HTTP request
        pipe.rpush("dispatch:queue", str(order_id))

    if target in ("DELIVERED", "CANCELLED") and assigned_rider_id is not None:
        pipe.srem(f"rider:active_orders:{assigned_rider_id}", str(order_id))

    pipe.publish(
        f"order:track:{order_id}",
        json.dumps(
            {
                "event": "ORDER_STATUS_CHANGED",
                "order_id": str(order_id),
                "status": target,
                "payment_status": order_dict["payment_status"],
                "assigned_rider_id": order_dict["assigned_rider_id"],
                "rider_location": rider_loc,
                "eta_seconds": order_dict["eta_seconds"],
                "eta_minutes": order_dict["eta_minutes"],
                "timestamp": int(time.time()),
            }
        ),
    )
    await pipe.execute()

    return order_dict
