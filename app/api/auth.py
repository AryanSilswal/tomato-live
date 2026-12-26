from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from app.schemas.auth import AuthResponse, LoginRequest, RegisterRequest, UserOut
from app.services.auth_service import (
    CurrentUser,
    get_current_user,
    get_user_profile,
    login_user,
    register_user,
)

router = APIRouter(prefix="/api/auth", tags=["Auth"])


@router.post("/register", response_model=AuthResponse, status_code=201)
async def register(payload: RegisterRequest, request: Request) -> AuthResponse:
    """Register a customer, restaurant, or rider account and return a JWT bearer token."""
    return await register_user(request, payload)


@router.post("/login", response_model=AuthResponse)
async def login(payload: LoginRequest, request: Request) -> AuthResponse:
    """Authenticate with email and password and return a JWT bearer token."""
    return await login_user(request, payload)


@router.get("/me", response_model=UserOut)
async def me(request: Request, current_user: CurrentUser = Depends(get_current_user)) -> UserOut:
    """Return the authenticated caller's user profile."""
    return await get_user_profile(request.app.state.db_pool, current_user.id)
