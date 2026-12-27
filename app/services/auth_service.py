from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Callable

import asyncpg
from fastapi import Depends, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import create_access_token, hash_password, verify_password, decode_access_token
from app.schemas.auth import AuthResponse, LoginRequest, RegisterRequest, UserOut

bearer_scheme = HTTPBearer(
    auto_error=False,
    bearerFormat="JWT",
    description="JWT Bearer token obtained from POST /api/auth/login or /api/eval/actors",
)


@dataclass(frozen=True)
class CurrentUser:
    id: uuid.UUID
    role: str
    email: str


def _parse_bearer(authorization: str | None) -> str | None:
    if not authorization:
        return None
    parts = authorization.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AppError(401, "INVALID_AUTH_HEADER", "Authorization header must use Bearer <token>")
    return parts[1].strip()


def _extract_bearer_token(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None,
) -> str | None:
    if credentials is not None:
        token = credentials.credentials.strip()
        if not token:
            raise AppError(401, "INVALID_AUTH_HEADER", "Authorization header must use Bearer <token>")
        return token

    raw_auth = request.headers.get("authorization")
    if raw_auth:
        return _parse_bearer(raw_auth)
    return None


def _decode_user_from_token(raw_token: str) -> CurrentUser:
    settings = get_settings()
    payload = decode_access_token(
        raw_token,
        secret=settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
    )
    try:
        user_id = uuid.UUID(str(payload["sub"]))
    except ValueError as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid user identifier in token") from exc

    return CurrentUser(id=user_id, role=str(payload["role"]), email=str(payload.get("email", "")))


async def get_current_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> CurrentUser:
    """Authenticate caller from Authorization: Bearer <jwt> header."""
    token = _extract_bearer_token(request, credentials)
    if not token:
        raise AppError(401, "UNAUTHORIZED", "Authentication required")
    return _decode_user_from_token(token)


async def get_sse_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    token: str | None = Query(default=None),
) -> CurrentUser:
    """Authenticate SSE clients via Authorization Bearer header or ?token=<jwt> query param."""
    raw_token = _extract_bearer_token(request, credentials)
    if not raw_token:
        raw_token = token.strip() if token else None
    if not raw_token:
        raise AppError(401, "UNAUTHORIZED", "Authentication token required via header or ?token=")
    return _decode_user_from_token(raw_token)


def require_roles(*allowed_roles: str) -> Callable[..., CurrentUser]:
    """Dependency enforcing role-based access control."""

    async def dependency(user: CurrentUser = Depends(get_current_user)) -> CurrentUser:
        if user.role not in allowed_roles:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{user.role}' is not permitted to perform this action",
                details={"allowed_roles": list(allowed_roles)},
            )
        return user

    return dependency


async def register_user(request: Request, req: RegisterRequest) -> AuthResponse:
    """Register a new customer, restaurant, or rider and return a signed JWT."""
    pool: asyncpg.Pool = request.app.state.db_pool
    redis = request.app.state.redis
    settings = get_settings()

    email = req.email.strip().lower()
    user_id = uuid.uuid4()
    pw_hash = await hash_password(req.password)

    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    """
                    INSERT INTO users (id, email, name, role, password_hash)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    user_id,
                    email,
                    req.name.strip(),
                    req.role,
                    pw_hash,
                )
                if req.role == "restaurant":
                    lat = req.lat if req.lat is not None else 12.9716
                    lng = req.lng if req.lng is not None else 77.5946
                    await conn.execute(
                        """
                        INSERT INTO restaurants (id, name, lat, lng)
                        VALUES ($1, $2, $3, $4)
                        """,
                        user_id,
                        req.name.strip(),
                        lat,
                        lng,
                    )
                elif req.role == "rider":
                    capacity = req.capacity if req.capacity is not None else 2
                    await conn.execute(
                        """
                        INSERT INTO riders (id, name, capacity, active_order_count)
                        VALUES ($1, $2, $3, 0)
                        """,
                        user_id,
                        req.name.strip(),
                        capacity,
                    )
    except asyncpg.UniqueViolationError as exc:
        raise AppError(409, "EMAIL_ALREADY_EXISTS", "An account with this email already exists") from exc

    if req.role == "rider" and req.lat is not None and req.lng is not None:
        import time

        now_unix = int(time.time())
        pipe = redis.pipeline(transaction=False)
        pipe.geoadd("riders:geo", (req.lng, req.lat, str(user_id)))
        pipe.zadd("riders:last_seen", {str(user_id): now_unix})
        pipe.hset(
            f"rider:loc:{user_id}",
            mapping={"lat": str(req.lat), "lng": str(req.lng), "updated_at": str(now_unix)},
        )
        await pipe.execute()

    token = create_access_token(
        user_id=str(user_id),
        role=req.role,
        email=email,
        secret=settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
        expire_minutes=settings.jwt_expire_minutes,
    )
    return AuthResponse(
        access_token=token,
        token=token,
        user=UserOut(id=str(user_id), email=email, name=req.name.strip(), role=req.role),
    )


async def login_user(request: Request, req: LoginRequest) -> AuthResponse:
    """Authenticate an existing user and issue a signed JWT."""
    pool: asyncpg.Pool = request.app.state.db_pool
    settings = get_settings()
    email = req.email.strip().lower()

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, email, name, role, password_hash FROM users WHERE email = $1",
            email,
        )

    if row is None or not await verify_password(req.password, row["password_hash"]):
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    token = create_access_token(
        user_id=str(row["id"]),
        role=row["role"],
        email=row["email"],
        secret=settings.jwt_secret,
        algorithm=settings.jwt_algorithm,
        expire_minutes=settings.jwt_expire_minutes,
    )
    return AuthResponse(
        access_token=token,
        token=token,
        user=UserOut(id=str(row["id"]), email=row["email"], name=row["name"], role=row["role"]),
    )


async def get_user_profile(pool: asyncpg.Pool, user_id: uuid.UUID) -> UserOut:
    """Fetch authenticated user profile from PostgreSQL."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, email, name, role FROM users WHERE id = $1",
            user_id,
        )
    if row is None:
        raise AppError(404, "USER_NOT_FOUND", "Authenticated user record not found")
    return UserOut(id=str(row["id"]), email=row["email"], name=row["name"], role=row["role"])
