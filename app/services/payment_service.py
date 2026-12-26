from __future__ import annotations

import json
import time
from typing import Any

import asyncpg
import redis.asyncio as aioredis

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import verify_webhook_signature
from app.schemas.payments import PaymentWebhookPayload


async def process_payment_webhook(
    *,
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    raw_body: bytes,
    signature_header: str | None,
) -> dict[str, Any]:
    """Verify HMAC-SHA256 webhook signature, reject replays, and mark order payment_status."""
    settings = get_settings()

    # Read raw bytes BEFORE parsing JSON to verify HMAC-SHA256 over "<t>.<raw_body>"
    verify_webhook_signature(
        raw_body=raw_body,
        signature_header=signature_header,
        secret=settings.payment_webhook_secret,
        max_age_seconds=300,
    )

    try:
        raw_json = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(400, "INVALID_JSON", "Webhook body must be valid JSON") from exc

    payload = PaymentWebhookPayload.model_validate(raw_json)
    order_id = payload.data.order_id

    async with pool.acquire() as conn:
        async with conn.transaction():
            inserted = await conn.fetchrow(
                """
                INSERT INTO webhook_events (event_id, event_type, order_id, payload)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                payload.id,
                payload.type,
                order_id,
                raw_json,
            )
            if inserted is None:
                raise AppError(
                    409,
                    "WEBHOOK_REPLAYED",
                    f"Webhook event '{payload.id}' has already been processed",
                )

            order_row = await conn.fetchrow(
                "SELECT id, status, payment_status FROM orders WHERE id = $1 FOR UPDATE",
                order_id,
            )
            if order_row is None:
                raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

            new_payment_status = order_row["payment_status"]
            if payload.type == "payment.succeeded":
                new_payment_status = "PAID"
                await conn.execute(
                    """
                    UPDATE orders
                    SET payment_status = 'PAID',
                        paid_at = COALESCE(paid_at, NOW()),
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    order_id,
                )
            elif payload.type == "payment.failed":
                new_payment_status = "FAILED"
                await conn.execute(
                    """
                    UPDATE orders
                    SET payment_status = 'FAILED',
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    order_id,
                )

    event_msg = json.dumps(
        {
            "event": "PAYMENT_UPDATED",
            "order_id": str(order_id),
            "payment_status": new_payment_status,
            "webhook_event_id": payload.id,
            "timestamp": int(time.time()),
        }
    )
    await redis.publish(f"order:track:{order_id}", event_msg)

    return {
        "received": True,
        "event_id": payload.id,
        "type": payload.type,
        "order_id": str(order_id),
        "payment_status": new_payment_status,
    }
