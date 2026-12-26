from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from app.schemas.eval import LatLng

OrderStatusLiteral = Literal[
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
]


class OrderItemIn(BaseModel):
    name: str = Field(default="Item", min_length=1, max_length=200)
    menu_item_id: str | None = None
    qty: int | None = Field(default=None, ge=1, le=100)
    quantity: int | None = Field(default=None, ge=1, le=100)
    price: float | None = Field(default=None, ge=0.0)
    unit_price: float | None = Field(default=None, ge=0.0)

    def resolved_qty(self) -> int:
        return self.qty if self.qty is not None else (self.quantity if self.quantity is not None else 1)

    def resolved_price(self) -> float:
        return self.price if self.price is not None else (self.unit_price if self.unit_price is not None else 0.0)


class CreateOrderRequest(BaseModel):
    restaurant_id: uuid.UUID
    customer_id: uuid.UUID | None = None
    items: list[OrderItemIn | str] = Field(default_factory=list)
    total: float | None = Field(default=None, gt=0.0)
    amount: float | None = Field(default=None, gt=0.0)
    delivery_location: LatLng | None = None
    dropoff: LatLng | None = None
    delivery_lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    delivery_lng: float | None = Field(default=None, ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def validate_payload(self) -> "CreateOrderRequest":
        if (self.delivery_lat is None) != (self.delivery_lng is None):
            raise ValueError("Both delivery_lat and delivery_lng must be provided together")

        explicit_total = self.total if self.total is not None else self.amount
        computed_total = 0.0
        for item in self.items:
            if isinstance(item, OrderItemIn):
                computed_total += item.resolved_price() * item.resolved_qty()

        if explicit_total is None and computed_total <= 0:
            raise ValueError("Provide either a positive total/amount or items with positive prices")
        return self

    def resolved_items_and_total(self) -> tuple[list[dict[str, Any]], float]:
        normalized_items: list[dict[str, Any]] = []
        computed = 0.0
        for idx, item in enumerate(self.items):
            if isinstance(item, str):
                normalized_items.append({"name": item, "qty": 1, "price": 0.0})
            else:
                q = item.resolved_qty()
                p = round(item.resolved_price(), 2)
                computed += p * q
                normalized_items.append(
                    {
                        "name": item.name,
                        "menu_item_id": item.menu_item_id,
                        "qty": q,
                        "price": p,
                    }
                )
        explicit = self.total if self.total is not None else self.amount
        final_total = round(float(explicit if explicit is not None else computed), 2)
        if not normalized_items:
            normalized_items = [{"name": "Order Total", "qty": 1, "price": final_total}]
        return normalized_items, final_total

    def resolved_delivery_location(self, rest_lat: float, rest_lng: float) -> tuple[float, float]:
        loc = self.delivery_location or self.dropoff
        if loc is not None:
            return loc.lat, loc.lng
        if self.delivery_lat is not None and self.delivery_lng is not None:
            return self.delivery_lat, self.delivery_lng
        return round(rest_lat + 0.015, 6), round(rest_lng + 0.015, 6)


class OrderStatusTransitionRequest(BaseModel):
    status: OrderStatusLiteral
    reason: str | None = Field(default=None, max_length=500)

    @field_validator("status", mode="before")
    @classmethod
    def normalize_status(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().upper()
        return value


class RiderLocationOut(BaseModel):
    lat: float
    lng: float
    updated_at: int | None = None
    speed_kmh: float | None = None


class OrderOut(BaseModel):
    id: str
    status: str
    payment_status: str
    total: float
    customer_id: str
    restaurant_id: str
    assigned_rider_id: str | None = None
    items: list[dict[str, Any]]
    delivery_location: LatLng
    restaurant_location: LatLng
    rider_location: RiderLocationOut | None = None
    eta_seconds: int | None = None
    eta_minutes: float | None = None
    is_batched: bool = False
    batch_id: str | None = None
    surge_multiplier: float = 1.0
    cancellation_reason: str | None = None
    placed_at: datetime
    paid_at: datetime | None = None
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    assigned_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    updated_at: datetime
