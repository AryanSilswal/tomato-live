from __future__ import annotations

import uuid

from pydantic import BaseModel, Field


class PaymentWebhookData(BaseModel):
    order_id: uuid.UUID
    amount: float = Field(..., gt=0.0)


class PaymentWebhookPayload(BaseModel):
    id: str = Field(..., min_length=1, max_length=255)
    type: str = Field(..., min_length=1, max_length=100)
    data: PaymentWebhookData
