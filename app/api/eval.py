from __future__ import annotations

from fastapi import APIRouter, Request

from app.core.config import get_settings
from app.core.errors import AppError
from app.schemas.eval import EvalActorsRequest, EvalActorsResponse
from app.services.eval_service import seed_eval_actors

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(payload: EvalActorsRequest, request: Request) -> EvalActorsResponse:
    """Bulk-create evaluation actors with JWTs and online Redis GEO coordinates."""
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(404, "NOT_FOUND", "Endpoint not found")

    return await seed_eval_actors(
        request.app.state.db_pool,
        request.app.state.redis,
        payload,
    )
