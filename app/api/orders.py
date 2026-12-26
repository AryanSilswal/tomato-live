from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import Any

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from app.schemas.orders import CreateOrderRequest, OrderOut, OrderStatusTransitionRequest
from app.services.auth_service import CurrentUser, get_current_user, get_sse_user, require_roles
from app.services.order_service import create_order, get_order_details, transition_order_status

router = APIRouter(prefix="/api/orders", tags=["Orders & Tracking"])


@router.post("", response_model=OrderOut, status_code=201)
async def place_order(
    payload: CreateOrderRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    current_user: CurrentUser = Depends(require_roles("customer", "admin")),
) -> JSONResponse:
    """Place a new food order with Idempotency-Key replay protection."""
    status_code, order_dict = await create_order(
        pool=request.app.state.db_pool,
        redis=request.app.state.redis,
        current_user=current_user,
        req=payload,
        idempotency_key=idempotency_key,
    )
    return JSONResponse(status_code=status_code, content=order_dict)


@router.get("/{order_id}", response_model=OrderOut)
async def fetch_order(
    order_id: uuid.UUID,
    request: Request,
    current_user: CurrentUser = Depends(get_current_user),
) -> dict[str, Any]:
    """Fetch order state enriched with live rider location and ETA."""
    return await get_order_details(
        pool=request.app.state.db_pool,
        redis=request.app.state.redis,
        current_user=current_user,
        order_id=order_id,
    )


@router.post("/{order_id}/status", response_model=OrderOut)
async def update_order_status(
    order_id: uuid.UUID,
    payload: OrderStatusTransitionRequest,
    request: Request,
    current_user: CurrentUser = Depends(get_current_user),
) -> dict[str, Any]:
    """Transition an order through legal states and enqueue READY orders for async dispatch."""
    return await transition_order_status(
        pool=request.app.state.db_pool,
        redis=request.app.state.redis,
        current_user=current_user,
        order_id=order_id,
        req=payload,
    )


@router.get("/{order_id}/track")
async def stream_order_tracking(
    order_id: uuid.UUID,
    request: Request,
    max_events: int | None = Query(default=None, ge=1, le=1000),
    current_user: CurrentUser = Depends(get_sse_user),
) -> StreamingResponse:
    """Stream live order status, rider GPS coordinates, and ETA updates over SSE."""
    broadcaster = request.app.state.broadcaster
    order_key = str(order_id)
    queue = broadcaster.subscribe(order_key)

    try:
        snapshot = await get_order_details(
            pool=request.app.state.db_pool,
            redis=request.app.state.redis,
            current_user=current_user,
            order_id=order_id,
        )
    except Exception:
        broadcaster.unsubscribe(order_key, queue)
        raise

    async def event_stream():
        emitted = 0
        last_keepalive = time.monotonic()
        try:
            initial_payload = {
                "event": "SNAPSHOT",
                "order_id": snapshot["id"],
                "status": snapshot["status"],
                "payment_status": snapshot["payment_status"],
                "assigned_rider_id": snapshot["assigned_rider_id"],
                "rider_location": snapshot["rider_location"],
                "eta_seconds": snapshot["eta_seconds"],
                "eta_minutes": snapshot["eta_minutes"],
                "surge_multiplier": snapshot["surge_multiplier"],
                "is_batched": snapshot["is_batched"],
                "updated_at": snapshot["updated_at"],
            }
            yield f"event: snapshot\ndata: {json.dumps(initial_payload)}\n\n"
            emitted += 1
            if max_events is not None and emitted >= max_events:
                return

            while True:
                if await request.is_disconnected():
                    break
                try:
                    data_str = await asyncio.wait_for(queue.get(), timeout=1.0)
                    yield f"event: update\ndata: {data_str}\n\n"
                    last_keepalive = time.monotonic()
                    emitted += 1
                    if max_events is not None and emitted >= max_events:
                        return
                except asyncio.TimeoutError:
                    now_m = time.monotonic()
                    if now_m - last_keepalive >= 15.0:
                        yield ": keepalive\n\n"
                        last_keepalive = now_m
        finally:
            broadcaster.unsubscribe(order_key, queue)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
