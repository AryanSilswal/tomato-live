from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from app.services.dispatch_service import get_surge_metrics

router = APIRouter(tags=["Observability"])


@router.get("/")
async def root_info() -> dict[str, str]:
    """Return service overview and discovery links."""
    return {
        "service": "Tomato Live",
        "status": "running",
        "docs": "/docs",
        "openapi": "/openapi.json",
        "health": "/health",
    }


@router.get("/health")
async def health_check(request: Request) -> JSONResponse:
    """Verify PostgreSQL and Redis readiness."""
    pg_ok = False
    redis_ok = False
    try:
        async with request.app.state.db_pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        pg_ok = True
    except Exception:
        pg_ok = False

    try:
        pong = await request.app.state.redis.ping()
        redis_ok = bool(pong)
    except Exception:
        redis_ok = False

    status_code = 200 if (pg_ok and redis_ok) else 503
    return JSONResponse(
        status_code=status_code,
        content={
            "status": "ok" if status_code == 200 else "degraded",
            "postgres": "up" if pg_ok else "down",
            "redis": "up" if redis_ok else "down",
        },
    )


@router.get("/api/metrics/surge")
async def surge_metrics(
    request: Request,
    lat: float | None = Query(default=None, ge=-90.0, le=90.0),
    lng: float | None = Query(default=None, ge=-180.0, le=180.0),
) -> dict[str, Any]:
    """Return real-time zone surge multipliers (Bonus 2)."""
    return await get_surge_metrics(
        request.app.state.db_pool,
        request.app.state.redis,
        lat=lat,
        lng=lng,
    )
