from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request

from app.schemas.support import SupportAskRequest, SupportAskResponse
from app.services.auth_service import CurrentUser, get_current_user, require_roles
from app.services.support_service import ask_support, list_ops_delays

router = APIRouter(tags=["AI Support & Ops"])


@router.post("/api/support/ask", response_model=SupportAskResponse)
async def support_ask(
    payload: SupportAskRequest,
    request: Request,
    current_user: CurrentUser = Depends(get_current_user),
) -> SupportAskResponse:
    """Answer order status and delay questions using live PostgreSQL and Redis tools."""
    return await ask_support(
        pool=request.app.state.db_pool,
        redis=request.app.state.redis,
        current_user=current_user,
        order_id=payload.order_id,
        question=payload.question,
    )


@router.get("/api/ops/delays")
async def ops_delays(
    request: Request,
    limit: int = Query(default=50, ge=1, le=500),
    _admin: CurrentUser = Depends(require_roles("admin")),
) -> dict[str, Any]:
    """List recent AI-classified operational delay events for ops triage."""
    return await list_ops_delays(request.app.state.db_pool, limit=limit)
