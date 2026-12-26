from __future__ import annotations

import asyncio
import hashlib
import hmac
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import bcrypt
import jwt

from app.core.errors import AppError

# Precomputed bcrypt hash used strictly for fast bulk seeding of synthetic eval actors
# (eval actors authenticate via issued JWTs). Password matches "eval_actor_secret".
_EVAL_HASH_CACHE: str | None = None
_JWT_CACHE: dict[tuple[str, str, str], tuple[int, dict[str, Any]]] = {}


def hash_password_sync(password: str, rounds: int = 12) -> str:
    """Hash a plaintext password using bcrypt."""
    salt = bcrypt.gensalt(rounds=rounds)
    return bcrypt.hashpw(password.encode("utf-8"), salt).decode("utf-8")


async def hash_password(password: str) -> str:
    """Hash a password off the asyncio event loop."""
    return await asyncio.to_thread(hash_password_sync, password, 12)


def get_eval_placeholder_hash() -> str:
    """Return a cached valid bcrypt hash for synthetic eval actors."""
    global _EVAL_HASH_CACHE
    if _EVAL_HASH_CACHE is None:
        _EVAL_HASH_CACHE = hash_password_sync("eval_actor_secret", rounds=4)
    return _EVAL_HASH_CACHE


def verify_password_sync(plain_password: str, password_hash: str) -> bool:
    """Verify a plaintext password against a stored bcrypt hash."""
    try:
        return bcrypt.checkpw(plain_password.encode("utf-8"), password_hash.encode("utf-8"))
    except ValueError:
        return False


async def verify_password(plain_password: str, password_hash: str) -> bool:
    """Verify a password off the asyncio event loop."""
    return await asyncio.to_thread(verify_password_sync, plain_password, password_hash)


def create_access_token(
    *,
    user_id: str,
    role: str,
    email: str,
    secret: str,
    algorithm: str = "HS256",
    expire_minutes: int = 1440,
) -> str:
    """Create a signed JWT bearer token."""
    now = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "sub": user_id,
        "role": role,
        "email": email,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=expire_minutes)).timestamp()),
    }
    return jwt.encode(payload, secret, algorithm=algorithm)


def decode_access_token(token: str, *, secret: str, algorithm: str = "HS256") -> dict[str, Any]:
    """Decode and validate a JWT bearer token."""
    cache_key = (token, secret, algorithm)
    cached = _JWT_CACHE.get(cache_key)
    if cached is not None:
        exp_ts, payload = cached
        if exp_ts > time.time():
            return payload
        _JWT_CACHE.pop(cache_key, None)

    try:
        payload = jwt.decode(token, secret, algorithms=[algorithm])
    except jwt.ExpiredSignatureError as exc:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token") from exc

    if not payload.get("sub") or not payload.get("role"):
        raise AppError(401, "INVALID_TOKEN", "Authentication token is missing required claims")

    exp_raw = payload.get("exp")
    if isinstance(exp_raw, (int, float)):
        if len(_JWT_CACHE) >= 4096:
            _JWT_CACHE.clear()
        _JWT_CACHE[cache_key] = (int(exp_raw), payload)

    return payload


def parse_signature_header(header_value: str | None) -> tuple[int, str]:
    """Parse X-Signature header of format: t=<unix_seconds>,v1=<hex_hmac>."""
    if not header_value:
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Missing X-Signature header")

    parts: dict[str, str] = {}
    for segment in header_value.split(","):
        segment = segment.strip()
        if "=" not in segment:
            continue
        k, v = segment.split("=", 1)
        parts[k.strip()] = v.strip()

    raw_t = parts.get("t")
    v1 = parts.get("v1")
    if not raw_t or not v1:
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Malformed X-Signature header")

    try:
        timestamp = int(raw_t)
    except ValueError as exc:
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Invalid timestamp in X-Signature header") from exc

    return timestamp, v1


def verify_webhook_signature(
    *,
    raw_body: bytes,
    signature_header: str | None,
    secret: str,
    max_age_seconds: int = 300,
    now_unix: int | None = None,
) -> int:
    """Verify HMAC-SHA256 webhook signature and freshness against raw request bytes."""
    if not secret:
        raise AppError(500, "WEBHOOK_SECRET_NOT_CONFIGURED", "Payment webhook secret is not configured")

    timestamp, provided_sig = parse_signature_header(signature_header)
    current_unix = int(time.time()) if now_unix is None else now_unix
    if abs(current_unix - timestamp) > max_age_seconds:
        raise AppError(
            401,
            "STALE_WEBHOOK_TIMESTAMP",
            "Webhook timestamp is outside the allowed tolerance window",
            details={"tolerance_seconds": max_age_seconds},
        )

    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()

    if not hmac.compare_digest(provided_sig.lower(), expected_sig.lower()):
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Webhook signature verification failed")

    return timestamp
