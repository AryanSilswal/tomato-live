from __future__ import annotations

from pydantic import BaseModel, Field


class RiderLocationPing(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    speed_kmh: float | None = Field(default=None, ge=0.0, le=200.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)


class RiderLocationAck(BaseModel):
    rider_id: str
    lat: float
    lng: float
    updated_at: int
    active_orders_updated: int


class OfferSummary(BaseModel):
    offer_id: str
    order_id: str


class RiderOffersResponse(BaseModel):
    offers: list[OfferSummary]


class OfferAcceptResponse(BaseModel):
    status: str
    offer_id: str
    order_id: str
    rider_id: str
    is_batched: bool
    batch_id: str | None = None
    eta_seconds: int | None = None
    eta_minutes: float | None = None
