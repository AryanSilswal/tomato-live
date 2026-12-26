from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, Request, Response

from app.core.errors import AppError
from app.schemas.riders import (
    OfferAcceptResponse,
    RiderLocationAck,
    RiderLocationPing,
    RiderOffersResponse,
)
from app.services.auth_service import CurrentUser, require_roles
from app.services.dispatch_service import accept_dispatch_offer, get_rider_pending_offers
from app.services.rider_service import ingest_rider_location

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def _assert_rider_access(current_user: CurrentUser, rider_id: uuid.UUID) -> None:
    if current_user.role != "admin" and current_user.id != rider_id:
        raise AppError(403, "FORBIDDEN", "You can only act on your own rider profile")


@router.post("/{rider_id}/location", response_model=RiderLocationAck)
async def update_rider_location(
    rider_id: uuid.UUID,
    payload: RiderLocationPing,
    request: Request,
    current_user: CurrentUser = Depends(require_roles("rider", "admin")),
) -> RiderLocationAck:
    """Ingest high-frequency rider GPS coordinates into Redis and stream live ETAs."""
    _assert_rider_access(current_user, rider_id)
    return await ingest_rider_location(
        pool=request.app.state.db_pool,
        redis=request.app.state.redis,
        rider_id=rider_id,
        ping=payload,
    )


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def list_rider_offers(
    rider_id: uuid.UUID,
    request: Request,
    current_user: CurrentUser = Depends(require_roles("rider", "admin")),
) -> RiderOffersResponse:
    """List currently active, non-expired PENDING dispatch offers for a rider."""
    _assert_rider_access(current_user, rider_id)
    res = await get_rider_pending_offers(
        request.app.state.db_pool,
        rider_id,
        redis=request.app.state.redis,
    )
    if not res.offers:
        return Response(content=b'{"offers":[]}', media_type="application/json")
    return res


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=OfferAcceptResponse)
async def accept_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    request: Request,
    current_user: CurrentUser = Depends(require_roles("rider", "admin")),
) -> OfferAcceptResponse:
    """Atomically accept a dispatch offer with capacity and expiry enforcement."""
    _assert_rider_access(current_user, rider_id)
    return await accept_dispatch_offer(
        pool=request.app.state.db_pool,
        redis=request.app.state.redis,
        rider_id=rider_id,
        offer_id=offer_id,
    )
