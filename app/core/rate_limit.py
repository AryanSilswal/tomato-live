from __future__ import annotations

import json
import time

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.config import get_settings
from app.core.errors import error_payload
from app.core.security import decode_access_token

SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local current = redis.call('ZCARD', key)
if current >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_after = 1
    if #oldest >= 2 then
        retry_after = math.max(1, math.ceil((tonumber(oldest[2]) + window - now) / 1000))
    end
    return {0, 0, retry_after}
end
redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window + 1000)
return {1, limit - current - 1, 0}
"""

EXEMPT_PATHS = {"/", "/health", "/docs", "/openapi.json", "/redoc", "/favicon.ico"}
_MEMBER_SEQ = 0


class SlidingWindowRateLimitMiddleware:
    """Pure-ASGI Redis sliding-window rate limiter returning 429 on abuse."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        settings = get_settings()
        path = scope.get("path", "")

        if (
            not settings.rate_limit_enabled
            or path in EXEMPT_PATHS
            or path.startswith("/api/eval/")
        ):
            await self.app(scope, receive, send)
            return

        app = scope.get("app")
        redis = getattr(getattr(app, "state", None), "redis", None)
        if redis is None:
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        client = scope.get("client")
        client_ip = client[0] if client else "unknown"
        query_string = scope.get("query_string", b"").decode("latin-1")

        bucket_key, limit = self._resolve_bucket_and_limit(
            path=path,
            headers=headers,
            query_string=query_string,
            client_ip=client_ip,
        )
        global _MEMBER_SEQ
        now_ms = int(time.time() * 1000)
        window_ms = 60_000
        _MEMBER_SEQ = (_MEMBER_SEQ + 1) & 0xFFFFFFFF
        member = f"{now_ms}:{_MEMBER_SEQ:x}"

        try:
            allowed, remaining, retry_after = await redis.eval(
                SLIDING_WINDOW_LUA,
                1,
                bucket_key,
                now_ms,
                window_ms,
                limit,
                member,
            )
        except Exception:
            await self.app(scope, receive, send)
            return

        rl_headers = [
            (b"x-ratelimit-limit", str(limit).encode("ascii")),
            (b"x-ratelimit-remaining", str(max(0, int(remaining))).encode("ascii")),
        ]

        if int(allowed) == 0:
            retry_secs = max(1, int(retry_after))
            body = json.dumps(
                error_payload(
                    code="RATE_LIMIT_EXCEEDED",
                    message="Too many requests. Please retry after the cooldown window.",
                    details={"limit_per_minute": limit, "retry_after_seconds": retry_secs},
                )
            ).encode("utf-8")
            resp_headers = rl_headers + [
                (b"retry-after", str(retry_secs).encode("ascii")),
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode("ascii")),
            ]
            await send({"type": "http.response.start", "status": 429, "headers": resp_headers})
            await send({"type": "http.response.body", "body": body})
            return

        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                mutable = MutableHeaders(scope=message)
                mutable["X-RateLimit-Limit"] = str(limit)
                mutable["X-RateLimit-Remaining"] = str(max(0, int(remaining)))
            await send(message)

        await self.app(scope, receive, send_with_headers)

    def _resolve_bucket_and_limit(
        self,
        *,
        path: str,
        headers: Headers,
        query_string: str,
        client_ip: str,
    ) -> tuple[str, int]:
        settings = get_settings()

        if path.startswith("/api/payments/webhook"):
            return f"rl:webhook:{client_ip}", 3000

        if path.startswith("/api/auth/"):
            return f"rl:auth:{client_ip}", settings.rate_limit_auth_per_min

        actor_id, role = self._extract_actor(headers, query_string)
        identity = actor_id or f"ip:{client_ip}"

        if path.startswith("/api/support/ask"):
            return f"rl:support:{identity}", settings.rate_limit_support_per_min

        role_limits = {
            "customer": settings.rate_limit_customer_per_min,
            "restaurant": settings.rate_limit_restaurant_per_min,
            "rider": settings.rate_limit_rider_per_min,
            "admin": settings.rate_limit_admin_per_min,
        }
        limit = role_limits.get(role or "", settings.rate_limit_customer_per_min)
        return f"rl:api:{role or 'anon'}:{identity}", limit

    @staticmethod
    def _extract_actor(headers: Headers, query_string: str) -> tuple[str | None, str | None]:
        settings = get_settings()
        token: str | None = None
        auth_header = headers.get("authorization")
        if auth_header and auth_header.lower().startswith("bearer "):
            token = auth_header[7:].strip()
        elif "token=" in query_string:
            for pair in query_string.split("&"):
                if pair.startswith("token="):
                    token = pair[6:].strip()
                    break

        if not token:
            return None, None
        try:
            payload = decode_access_token(
                token,
                secret=settings.jwt_secret,
                algorithm=settings.jwt_algorithm,
            )
            return str(payload["sub"]), str(payload["role"])
        except Exception:
            return None, None
