from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from typing import AsyncGenerator

import asyncpg
import httpx
import pytest
import redis.asyncio as aioredis

TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql://tomato:tomato_dev_password@127.0.0.1:5434/tomato_live_test",
)
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6379/1")
TEST_WEBHOOK_SECRET = "test_webhook_secret_for_pytest_only"
TEST_JWT_SECRET = "test_jwt_secret_for_pytest_must_be_at_least_32_bytes_long"


def sign_webhook(body_bytes: bytes, *, secret: str = TEST_WEBHOOK_SECRET, ts: int | None = None) -> str:
    """Compute X-Signature header for test webhook requests."""
    timestamp = int(time.time()) if ts is None else ts
    msg = f"{timestamp}.".encode("utf-8") + body_bytes
    sig = hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={sig}"


async def reset_test_stores(database_url: str, redis_url: str) -> None:
    """Clean PostgreSQL tables and Redis test DB before each test."""
    conn = await asyncpg.connect(database_url)
    try:
        exists = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'users')"
        )
        if exists:
            await conn.execute(
                """
                TRUNCATE TABLE
                    ops_delay_events,
                    dispatch_offers,
                    webhook_events,
                    idempotency_keys,
                    orders,
                    riders,
                    restaurants,
                    users
                RESTART IDENTITY CASCADE
                """
            )
    finally:
        await conn.close()

    r = aioredis.from_url(redis_url, decode_responses=True)
    try:
        await r.flushdb()
    finally:
        await r.aclose()


@pytest.fixture
async def make_client():
    """Factory fixture launching a fresh FastAPI lifespan with configurable env overrides."""
    active_contexts = []

    async def _create(env_overrides: dict[str, str] | None = None) -> tuple[httpx.AsyncClient, object]:
        base_env = {
            "DATABASE_URL": TEST_DATABASE_URL,
            "REDIS_URL": TEST_REDIS_URL,
            "JWT_SECRET": TEST_JWT_SECRET,
            "ENABLE_EVAL_HOOKS": "true",
            "PAYMENT_WEBHOOK_SECRET": TEST_WEBHOOK_SECRET,
            "OFFER_TTL_SECONDS": "30",
            "RIDER_OFFLINE_SECONDS": "60",
            "DISPATCH_REAPER_INTERVAL_SECONDS": "0.25",
            "OFFLINE_REAPER_INTERVAL_SECONDS": "1.0",
            "GEMINI_API_KEY": "",
            "RATE_LIMIT_ENABLED": "true",
            "RATE_LIMIT_CUSTOMER_PER_MIN": "500",
            "RATE_LIMIT_RESTAURANT_PER_MIN": "500",
            "RATE_LIMIT_RIDER_PER_MIN": "500",
            "RATE_LIMIT_ADMIN_PER_MIN": "1000",
            "RATE_LIMIT_AUTH_PER_MIN": "200",
            "RATE_LIMIT_SUPPORT_PER_MIN": "50",
        }
        if env_overrides:
            base_env.update(env_overrides)

        prev_env = {k: os.environ.get(k) for k in base_env}
        os.environ.update(base_env)

        from app.core.config import get_settings

        get_settings.cache_clear()
        await reset_test_stores(TEST_DATABASE_URL, TEST_REDIS_URL)

        from app.main import create_app

        app = create_app()
        lifespan_cm = app.router.lifespan_context(app)
        await lifespan_cm.__aenter__()
        transport = httpx.ASGITransport(app=app)
        client = httpx.AsyncClient(transport=transport, base_url="http://testserver")
        active_contexts.append((client, lifespan_cm, prev_env, get_settings))
        return client, app

    yield _create

    for client, lifespan_cm, prev_env, get_settings in reversed(active_contexts):
        await client.aclose()
        await lifespan_cm.__aexit__(None, None, None)
        for k, v in prev_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        get_settings.cache_clear()


@pytest.fixture
async def client(make_client) -> AsyncGenerator[httpx.AsyncClient, None]:
    """Default isolated ASGI test client with live Postgres, Redis, and background workers."""
    c, _app = await make_client()
    yield c


@pytest.fixture
async def seed_actors(client: httpx.AsyncClient):
    """Helper fixture to seed riders, restaurants, and customers via /api/eval/actors."""

    async def _seed(
        riders: int = 2,
        restaurants: int = 1,
        customers: int = 1,
        lat: float = 12.9716,
        lng: float = 77.5946,
        rider_capacity: int = 2,
    ) -> dict:
        resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": riders,
                "restaurants": restaurants,
                "customers": customers,
                "near": {"lat": lat, "lng": lng},
                "rider_capacity": rider_capacity,
            },
        )
        assert resp.status_code == 200, resp.text
        return resp.json()

    return _seed


async def pay_order(client: httpx.AsyncClient, order_id: str, amount: float = 250.0, event_id: str | None = None) -> httpx.Response:
    """Helper to sign and deliver a payment.succeeded webhook for an order."""
    ev_id = event_id or f"evt_{order_id}_{int(time.time() * 1000)}"
    payload = {
        "id": ev_id,
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": amount},
    }
    raw = json.dumps(payload).encode("utf-8")
    sig = sign_webhook(raw)
    return await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )
