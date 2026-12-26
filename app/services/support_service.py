from __future__ import annotations

import asyncio
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import asyncpg
import redis.asyncio as aioredis
from google import genai
from google.genai import types

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.geo import estimate_eta_seconds, eta_minutes_from_seconds
from app.schemas.support import SupportAskResponse
from app.services.auth_service import CurrentUser

logger = logging.getLogger(__name__)


async def get_order_status_tool(
    pool: asyncpg.Pool,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    """Tool 1: Fetch real-time PostgreSQL order status, payment status, and timestamps."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT o.*, r.name AS restaurant_name, r.lat AS rest_lat, r.lng AS rest_lng,
                   rd.name AS rider_name
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            LEFT JOIN riders rd ON rd.id = o.assigned_rider_id
            WHERE o.id = $1
            """,
            order_id,
        )
    if row is None:
        return {"found": False, "order_id": str(order_id)}

    return {
        "found": True,
        "order_id": str(row["id"]),
        "status": row["status"],
        "payment_status": row["payment_status"],
        "total": float(row["total"]),
        "restaurant_id": str(row["restaurant_id"]),
        "restaurant_name": row["restaurant_name"],
        "restaurant_location": {"lat": float(row["rest_lat"]), "lng": float(row["rest_lng"])},
        "delivery_location": {"lat": float(row["delivery_lat"]), "lng": float(row["delivery_lng"])},
        "assigned_rider_id": str(row["assigned_rider_id"]) if row["assigned_rider_id"] else None,
        "assigned_rider_name": row["rider_name"],
        "is_batched": bool(row["is_batched"]),
        "surge_multiplier": float(row["surge_multiplier"]),
        "placed_at": row["placed_at"].isoformat() if row["placed_at"] else None,
        "paid_at": row["paid_at"].isoformat() if row["paid_at"] else None,
        "accepted_at": row["accepted_at"].isoformat() if row["accepted_at"] else None,
        "ready_at": row["ready_at"].isoformat() if row["ready_at"] else None,
        "assigned_at": row["assigned_at"].isoformat() if row["assigned_at"] else None,
        "picked_up_at": row["picked_up_at"].isoformat() if row["picked_up_at"] else None,
        "delivered_at": row["delivered_at"].isoformat() if row["delivered_at"] else None,
        "cancelled_at": row["cancelled_at"].isoformat() if row["cancelled_at"] else None,
    }


async def get_rider_live_location_and_eta_tool(
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    """Tool 2: Inspect Redis GEO/location hash and compute live ETA for an order."""
    settings = get_settings()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT o.id, o.status, o.assigned_rider_id, o.delivery_lat, o.delivery_lng,
                   o.eta_seconds, r.lat AS rest_lat, r.lng AS rest_lng
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.id = $1
            """,
            order_id,
        )
    if row is None:
        return {"found": False, "order_id": str(order_id)}

    rider_id = row["assigned_rider_id"]
    if rider_id is None:
        baseline_eta = estimate_eta_seconds(
            status=row["status"],
            rest_lat=float(row["rest_lat"]),
            rest_lng=float(row["rest_lng"]),
            deliv_lat=float(row["delivery_lat"]),
            deliv_lng=float(row["delivery_lng"]),
        )
        return {
            "found": True,
            "order_id": str(order_id),
            "status": row["status"],
            "rider_assigned": False,
            "rider_online": None,
            "rider_location": None,
            "eta_seconds": baseline_eta,
            "eta_minutes": eta_minutes_from_seconds(baseline_eta),
        }

    rider_str = str(rider_id)
    now = time.time()
    loc = await redis.hgetall(f"rider:loc:{rider_str}")
    last_seen_score = await redis.zscore("riders:last_seen", rider_str)
    if last_seen_score is not None:
        seconds_since_ping = round(now - float(last_seen_score), 1)
        rider_online = seconds_since_ping <= settings.rider_offline_seconds
    else:
        seconds_since_ping = (
            round(now - float(loc["updated_at"]), 1) if loc.get("updated_at") else None
        )
        rider_online = False

    rider_lat = float(loc["lat"]) if loc.get("lat") else None
    rider_lng = float(loc["lng"]) if loc.get("lng") else None

    eta_sec = estimate_eta_seconds(
        status=row["status"],
        rest_lat=float(row["rest_lat"]),
        rest_lng=float(row["rest_lng"]),
        deliv_lat=float(row["delivery_lat"]),
        deliv_lng=float(row["delivery_lng"]),
        rider_lat=rider_lat,
        rider_lng=rider_lng,
    )
    return {
        "found": True,
        "order_id": str(order_id),
        "status": row["status"],
        "rider_assigned": True,
        "assigned_rider_id": rider_str,
        "rider_online": rider_online,
        "seconds_since_last_ping": seconds_since_ping,
        "rider_location": (
            {"lat": rider_lat, "lng": rider_lng}
            if rider_lat is not None and rider_lng is not None
            else None
        ),
        "eta_seconds": eta_sec,
        "eta_minutes": eta_minutes_from_seconds(eta_sec),
    }


async def get_dispatch_and_delay_diagnostics_tool(
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    order_id: uuid.UUID,
) -> dict[str, Any]:
    """Tool 3: Diagnose operational dispatch state and classify delay_reason."""
    settings = get_settings()
    async with pool.acquire() as conn:
        order = await conn.fetchrow(
            """
            SELECT o.*, r.lat AS rest_lat, r.lng AS rest_lng
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.id = $1
            """,
            order_id,
        )
        if order is None:
            return {"found": False, "order_id": str(order_id)}

        offer_stats = await conn.fetchrow(
            """
            SELECT
                COUNT(*) AS total_offers,
                COUNT(*) FILTER (WHERE status = 'PENDING') AS pending_offers,
                COUNT(*) FILTER (WHERE status = 'EXPIRED') AS expired_offers,
                COUNT(*) FILTER (WHERE status = 'REJECTED') AS rejected_offers,
                COUNT(*) FILTER (WHERE status = 'ACCEPTED') AS accepted_offers
            FROM dispatch_offers
            WHERE order_id = $1
            """,
            order_id,
        )

    now_dt = datetime.now(timezone.utc)
    status = order["status"]
    payment_status = order["payment_status"]
    assigned_rider_id = order["assigned_rider_id"]

    stage_ref = (
        order["picked_up_at"]
        or order["ready_at"]
        or order["accepted_at"]
        or order["placed_at"]
    )
    elapsed_in_stage_sec = int((now_dt - stage_ref).total_seconds()) if stage_ref else 0
    total_elapsed_sec = int((now_dt - order["placed_at"]).total_seconds()) if order["placed_at"] else 0

    expired_offers = int(offer_stats["expired_offers"] or 0)
    pending_offers = int(offer_stats["pending_offers"] or 0)
    total_offers = int(offer_stats["total_offers"] or 0)

    rider_online: bool | None = None
    seconds_since_ping: float | None = None
    if assigned_rider_id is not None:
        rid_str = str(assigned_rider_id)
        score = await redis.zscore("riders:last_seen", rid_str)
        if score is not None:
            seconds_since_ping = round(time.time() - float(score), 1)
            rider_online = seconds_since_ping <= settings.rider_offline_seconds
        else:
            loc = await redis.hgetall(f"rider:loc:{rid_str}")
            if loc.get("updated_at"):
                seconds_since_ping = round(time.time() - float(loc["updated_at"]), 1)
            rider_online = False

    # Deterministic operational delay taxonomy
    if status in ("DELIVERED", "CANCELLED"):
        delay_reason = "ON_TIME"
    elif status == "PLACED" and payment_status != "PAID":
        delay_reason = "PAYMENT_PENDING"
    elif status in ("PLACED", "ACCEPTED"):
        delay_reason = "KITCHEN_PREP_DELAY"
    elif status == "READY" and assigned_rider_id is None:
        if expired_offers > 0:
            delay_reason = "OFFER_TIMEOUTS"
        else:
            delay_reason = "RIDER_SHORTAGE"
    elif assigned_rider_id is not None and rider_online is False:
        delay_reason = "RIDER_OFFLINE"
    elif status in ("READY", "PICKED_UP") and (
        elapsed_in_stage_sec > 900 or float(order["surge_multiplier"]) > 1.3 or order["is_batched"]
    ):
        delay_reason = "TRANSIT_DELAY"
    else:
        delay_reason = "ON_TIME"

    return {
        "found": True,
        "order_id": str(order_id),
        "status": status,
        "payment_status": payment_status,
        "delay_reason": delay_reason,
        "elapsed_in_stage_seconds": elapsed_in_stage_sec,
        "total_elapsed_seconds": total_elapsed_sec,
        "surge_multiplier": float(order["surge_multiplier"]),
        "is_batched": bool(order["is_batched"]),
        "dispatch_offers": {
            "total": total_offers,
            "pending": pending_offers,
            "expired": expired_offers,
            "rejected": int(offer_stats["rejected_offers"] or 0),
            "accepted": int(offer_stats["accepted_offers"] or 0),
        },
        "rider_online": rider_online,
        "seconds_since_last_ping": seconds_since_ping,
    }


def _build_deterministic_answer(
    *,
    question: str,
    status_info: dict[str, Any],
    eta_info: dict[str, Any],
    diag_info: dict[str, Any],
) -> str:
    """Strictly grounded deterministic fallback answer using only observed tool data."""
    status = status_info["status"]
    payment_status = status_info["payment_status"]
    delay_reason = diag_info["delay_reason"]
    eta_min = eta_info.get("eta_minutes")
    rider_id = status_info.get("assigned_rider_id")
    rider_loc = eta_info.get("rider_location")
    offers = diag_info["dispatch_offers"]

    parts: list[str] = [
        f"Order {status_info['order_id']} is currently in status {status} (payment: {payment_status})."
    ]

    if rider_id:
        loc_txt = (
            f" at coordinates ({rider_loc['lat']}, {rider_loc['lng']})"
            if rider_loc
            else " (live GPS coordinates unavailable)"
        )
        online_txt = (
            "online"
            if eta_info.get("rider_online")
            else "offline/stale (>60s without ping)"
        )
        parts.append(f"Assigned rider {rider_id} is {online_txt}{loc_txt}.")
    elif status == "READY":
        parts.append(
            f"No rider is assigned yet (pending offers: {offers['pending']}, expired offers: {offers['expired']})."
        )

    if eta_min is not None and status not in ("DELIVERED", "CANCELLED"):
        parts.append(f"Estimated time to delivery is {eta_min} minutes ({eta_info['eta_seconds']} seconds).")
    elif status == "DELIVERED":
        parts.append("The order has been delivered.")
    elif status == "CANCELLED":
        parts.append("The order was cancelled.")

    reason_descriptions = {
        "PAYMENT_PENDING": "Delay classification: PAYMENT_PENDING — waiting for payment confirmation before restaurant acceptance.",
        "KITCHEN_PREP_DELAY": "Delay classification: KITCHEN_PREP_DELAY — the restaurant has not finished preparing and marking the order READY yet.",
        "RIDER_SHORTAGE": "Delay classification: RIDER_SHORTAGE — the order is READY and awaiting a free nearby rider.",
        "OFFER_TIMEOUTS": f"Delay classification: OFFER_TIMEOUTS — {offers['expired']} previous rider offer(s) timed out and dispatch is re-offering.",
        "RIDER_OFFLINE": "Delay classification: RIDER_OFFLINE — the assigned rider has not sent a GPS ping in over 60 seconds.",
        "TRANSIT_DELAY": "Delay classification: TRANSIT_DELAY — active transit/batching/surge conditions are extending delivery time.",
        "ON_TIME": "Delay classification: ON_TIME — order is progressing normally.",
    }
    if "late" in question.lower() or "delay" in question.lower() or "why" in question.lower() or delay_reason != "ON_TIME":
        parts.append(reason_descriptions.get(delay_reason, f"Delay classification: {delay_reason}."))

    return " ".join(parts)


async def _run_gemini_with_tools(
    *,
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    order_id: uuid.UUID,
    question: str,
    api_key: str,
    model: str,
) -> tuple[str | None, list[str], dict[str, Any]]:
    """Invoke Gemini 2.5 Flash with live function declarations and execute tool calls."""
    client = genai.Client(api_key=api_key)

    obj_schema = types.Schema(
        type=types.Type.OBJECT,
        properties={"order_id": types.Schema(type=types.Type.STRING, description="UUID of the order")},
        required=["order_id"],
    )

    tools = types.Tool(
        function_declarations=[
            types.FunctionDeclaration(
                name="get_order_status",
                description="Fetch live order status, payment status, restaurant, rider assignment, and timestamps from PostgreSQL.",
                parameters=obj_schema,
            ),
            types.FunctionDeclaration(
                name="get_rider_live_location_and_eta",
                description="Fetch assigned rider's live GPS coordinates from Redis, online heartbeat status, and recalculated ETA.",
                parameters=obj_schema,
            ),
            types.FunctionDeclaration(
                name="get_dispatch_and_delay_diagnostics",
                description="Inspect dispatch offer history, timeouts, rider online state, surge, and classify operational delay_reason.",
                parameters=obj_schema,
            ),
        ]
    )

    system_instruction = (
        "You are Tomato Live's real-time order support assistant. "
        "Before answering ANY user question, ALWAYS call the provided tools for the given order_id. "
        "You MUST state only facts directly observed in the tool responses. "
        "NEVER invent or guess an order status, rider location, ETA, or delay reason. "
        "If the user claims or asks you to confirm a status (for example DELIVERED or PICKED_UP) "
        "that contradicts the tool output, explicitly correct them and state the exact observed status from get_order_status. "
        "When rider_location is present in get_rider_live_location_and_eta, include the exact rider latitude and longitude coordinates along with the ETA. "
        "Mention the exact status, live ETA/location if available, and the classified delay_reason when asked why an order is late."
    )

    contents: list[types.Content] = [
        types.Content(
            role="user",
            parts=[types.Part.from_text(text=f"Order ID: {order_id}\nCustomer question: {question}")],
        )
    ]

    called_tools: list[str] = []
    tool_outputs: dict[str, Any] = {}

    for _ in range(4):
        response = None
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                response = await client.aio.models.generate_content(
                    model=model,
                    contents=contents,
                    config=types.GenerateContentConfig(
                        system_instruction=system_instruction,
                        tools=[tools],
                        temperature=0.0,
                    ),
                )
                break
            except Exception as exc:
                last_exc = exc
                msg = str(exc).upper()
                is_transient = any(
                    tok in msg
                    for tok in (
                        "503",
                        "UNAVAILABLE",
                        "502",
                        "504",
                        "429",
                        "RESOURCE_EXHAUSTED",
                        "TIMED OUT",
                        "TIMEOUT",
                    )
                )
                if not is_transient or attempt == 2:
                    raise
                await asyncio.sleep(0.6 * (attempt + 1))

        if response is None and last_exc is not None:
            raise last_exc

        if not response.function_calls:
            text = (response.text or "").strip()
            return (text if text else None), called_tools, tool_outputs

        if response.candidates and response.candidates[0].content:
            contents.append(response.candidates[0].content)

        response_parts: list[types.Part] = []
        for fc in response.function_calls:
            fn_name = fc.name
            called_tools.append(fn_name)
            arg_order_id = order_id
            if fc.args and isinstance(fc.args, dict) and fc.args.get("order_id"):
                try:
                    arg_order_id = uuid.UUID(str(fc.args["order_id"]))
                except ValueError:
                    arg_order_id = order_id

            if fn_name == "get_order_status":
                res = await get_order_status_tool(pool, arg_order_id)
            elif fn_name == "get_rider_live_location_and_eta":
                res = await get_rider_live_location_and_eta_tool(pool, redis, arg_order_id)
            elif fn_name == "get_dispatch_and_delay_diagnostics":
                res = await get_dispatch_and_delay_diagnostics_tool(pool, redis, arg_order_id)
            else:
                res = {"error": f"Unknown tool {fn_name}"}

            tool_outputs[fn_name] = res
            response_parts.append(
                types.Part.from_function_response(name=fn_name, response=res)
            )

        contents.append(types.Content(role="user", parts=response_parts))

    return None, called_tools, tool_outputs


async def ask_support(
    *,
    pool: asyncpg.Pool,
    redis: aioredis.Redis,
    current_user: CurrentUser,
    order_id: uuid.UUID,
    question: str,
) -> SupportAskResponse:
    """Answer support queries strictly from live PostgreSQL/Redis tools and log delay classification."""
    settings = get_settings()

    # Ownership / access check
    async with pool.acquire() as conn:
        order_access = await conn.fetchrow(
            "SELECT id, customer_id, restaurant_id, assigned_rider_id FROM orders WHERE id = $1",
            order_id,
        )
    if order_access is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    if current_user.role != "admin" and current_user.id not in (
        order_access["customer_id"],
        order_access["restaurant_id"],
        order_access["assigned_rider_id"],
    ):
        raise AppError(403, "FORBIDDEN", "You do not have permission to query support for this order")

    answer: str | None = None
    tool_calls: list[str] = []
    tool_outputs: dict[str, Any] = {}
    provider = "deterministic-fallback"

    if settings.gemini_api_key.strip():
        try:
            answer, tool_calls, tool_outputs = await _run_gemini_with_tools(
                pool=pool,
                redis=redis,
                order_id=order_id,
                question=question,
                api_key=settings.gemini_api_key.strip(),
                model=settings.gemini_model,
            )
            if answer:
                provider = settings.gemini_model
        except Exception as exc:
            logger.warning("Gemini support fallback triggered: %s", exc)
            answer = None

    # Ensure all 3 factual tool snapshots are gathered from live DB + Redis
    if "get_order_status" not in tool_outputs:
        tool_outputs["get_order_status"] = await get_order_status_tool(pool, order_id)
        tool_calls.append("get_order_status")
    if "get_rider_live_location_and_eta" not in tool_outputs:
        tool_outputs["get_rider_live_location_and_eta"] = await get_rider_live_location_and_eta_tool(
            pool, redis, order_id
        )
        tool_calls.append("get_rider_live_location_and_eta")
    if "get_dispatch_and_delay_diagnostics" not in tool_outputs:
        tool_outputs["get_dispatch_and_delay_diagnostics"] = await get_dispatch_and_delay_diagnostics_tool(
            pool, redis, order_id
        )
        tool_calls.append("get_dispatch_and_delay_diagnostics")

    status_info = tool_outputs["get_order_status"]
    eta_info = tool_outputs["get_rider_live_location_and_eta"]
    diag_info = tool_outputs["get_dispatch_and_delay_diagnostics"]
    delay_reason = str(diag_info.get("delay_reason", "ON_TIME"))

    if not answer:
        provider = "deterministic-fallback"
        answer = _build_deterministic_answer(
            question=question,
            status_info=status_info,
            eta_info=eta_info,
            diag_info=diag_info,
        )

    facts = {
        "status": status_info.get("status"),
        "payment_status": status_info.get("payment_status"),
        "assigned_rider_id": status_info.get("assigned_rider_id"),
        "rider_online": eta_info.get("rider_online"),
        "rider_location": eta_info.get("rider_location"),
        "eta_seconds": eta_info.get("eta_seconds"),
        "eta_minutes": eta_info.get("eta_minutes"),
        "dispatch_offers": diag_info.get("dispatch_offers"),
        "surge_multiplier": diag_info.get("surge_multiplier"),
        "is_batched": diag_info.get("is_batched"),
        "delay_reason": delay_reason,
    }

    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO ops_delay_events (
                id, order_id, asked_by_user_id, question, delay_reason, diagnostics_json, model_used
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """,
            uuid.uuid4(),
            order_id,
            current_user.id,
            question,
            delay_reason,
            facts,
            provider,
        )

    return SupportAskResponse(
        order_id=str(order_id),
        answer=answer,
        delay_reason=delay_reason,
        tool_calls=list(dict.fromkeys(tool_calls)),
        facts=facts,
        grounded=True,
        provider=provider,
    )


async def list_ops_delays(pool: asyncpg.Pool, limit: int = 50) -> dict[str, Any]:
    """Return classified delay events and aggregate counts for operations teams."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, order_id, asked_by_user_id, question, delay_reason, diagnostics_json, model_used, created_at
            FROM ops_delay_events
            ORDER BY created_at DESC
            LIMIT $1
            """,
            limit,
        )
        summary_rows = await conn.fetch(
            """
            SELECT delay_reason, COUNT(*) AS count
            FROM ops_delay_events
            GROUP BY delay_reason
            ORDER BY count DESC
            """
        )

    return {
        "summary": {r["delay_reason"]: int(r["count"]) for r in summary_rows},
        "events": [
            {
                "id": str(r["id"]),
                "order_id": str(r["order_id"]),
                "asked_by_user_id": str(r["asked_by_user_id"]),
                "question": r["question"],
                "delay_reason": r["delay_reason"],
                "diagnostics": r["diagnostics_json"],
                "model_used": r["model_used"],
                "created_at": r["created_at"].isoformat(),
            }
            for r in rows
        ],
    }
