from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Header, Request

from app.services.payment_service import process_payment_webhook

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
) -> dict[str, Any]:
    """Verify signed payment provider webhook and mark order payment status."""
    raw_body = await request.body()
    return await process_payment_webhook(
        pool=request.app.state.db_pool,
        redis=request.app.state.redis,
        raw_body=raw_body,
        signature_header=x_signature,
    )
