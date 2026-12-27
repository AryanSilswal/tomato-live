from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Header, Request

from app.services.payment_service import process_payment_webhook

router = APIRouter(prefix="/api/payments", tags=["Payments"])


WEBHOOK_OPENAPI_EXTRA: dict[str, Any] = {
    "requestBody": {
        "required": True,
        "description": "Signed payment event payload (HMAC-SHA256 verified over exact raw request bytes).",
        "content": {
            "application/json": {
                "schema": {
                    "type": "object",
                    "title": "PaymentWebhookPayload",
                    "required": ["id", "type", "data"],
                    "properties": {
                        "id": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": 255,
                            "example": "evt_demo_001",
                        },
                        "type": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": 100,
                            "example": "payment.succeeded",
                        },
                        "data": {
                            "type": "object",
                            "required": ["order_id", "amount"],
                            "properties": {
                                "order_id": {
                                    "type": "string",
                                    "format": "uuid",
                                    "example": "00000000-0000-0000-0000-000000000000",
                                },
                                "amount": {
                                    "type": "number",
                                    "exclusiveMinimum": 0.0,
                                    "example": 250.0,
                                },
                            },
                        },
                    },
                },
                "example": {
                    "id": "evt_demo_001",
                    "type": "payment.succeeded",
                    "data": {
                        "order_id": "00000000-0000-0000-0000-000000000000",
                        "amount": 250.0,
                    },
                },
            }
        },
    }
}


@router.post("/webhook", openapi_extra=WEBHOOK_OPENAPI_EXTRA)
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
