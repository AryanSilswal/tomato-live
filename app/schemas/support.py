from __future__ import annotations

import uuid
from typing import Any

from pydantic import BaseModel, Field


class SupportAskRequest(BaseModel):
    order_id: uuid.UUID
    question: str = Field(..., min_length=1, max_length=1000)


class SupportAskResponse(BaseModel):
    order_id: str
    answer: str
    delay_reason: str
    tool_calls: list[str]
    facts: dict[str, Any]
    grounded: bool = True
    provider: str
