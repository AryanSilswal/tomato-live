from __future__ import annotations

import json
import logging
import uuid
from pathlib import Path
from typing import Any

import asyncpg

from app.core.security import hash_password_sync

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

DEMO_ACCOUNTS = [
    {
        "id": uuid.UUID("11111111-1111-4111-8111-111111111101"),
        "email": "customer@tomato.live",
        "name": "Demo Customer",
        "role": "customer",
        "password": "tomato-demo-password",
    },
    {
        "id": uuid.UUID("11111111-1111-4111-8111-111111111102"),
        "email": "restaurant@tomato.live",
        "name": "Tomato Kitchen Indiranagar",
        "role": "restaurant",
        "password": "tomato-demo-password",
        "lat": 12.9716,
        "lng": 77.5946,
    },
    {
        "id": uuid.UUID("11111111-1111-4111-8111-111111111103"),
        "email": "rider@tomato.live",
        "name": "Demo Rider",
        "role": "rider",
        "password": "tomato-demo-password",
        "capacity": 2,
    },
    {
        "id": uuid.UUID("11111111-1111-4111-8111-111111111104"),
        "email": "admin@tomato.live",
        "name": "Tomato Ops Admin",
        "role": "admin",
        "password": "tomato-admin-password",
    },
]


async def _init_connection(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )
    await conn.set_type_codec(
        "json",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )


async def create_db_pool(database_url: str) -> asyncpg.Pool:
    """Create the asyncpg connection pool (compatible with Neon direct/pooler & free tiers)."""
    pool = await asyncpg.create_pool(
        dsn=database_url,
        min_size=2,
        max_size=20,
        command_timeout=30,
        statement_cache_size=0,
        init=_init_connection,
    )
    return pool


async def run_migrations(pool: asyncpg.Pool) -> None:
    """Apply SQL migrations idempotently under a PostgreSQL advisory lock."""
    migration_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock(884201)")
        try:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
            applied = {
                row["version"]
                for row in await conn.fetch("SELECT version FROM schema_migrations")
            }
            for migration_path in migration_files:
                version = migration_path.name
                if version in applied:
                    continue
                sql = migration_path.read_text(encoding="utf-8")
                async with conn.transaction():
                    await conn.execute(sql)
                    await conn.execute(
                        "INSERT INTO schema_migrations (version) VALUES ($1)",
                        version,
                    )
                logger.info("Applied migration %s", version)
        finally:
            await conn.execute("SELECT pg_advisory_unlock(884201)")


_DEMO_HASH_CACHE: dict[str, str] = {}


async def seed_demo_accounts(pool: asyncpg.Pool) -> dict[str, Any]:
    """Ensure deterministic demo accounts exist for all 4 roles."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            for account in DEMO_ACCOUNTS:
                existing = await conn.fetchrow(
                    "SELECT id FROM users WHERE email = $1", account["email"]
                )
                if existing:
                    continue
                pw = account["password"]
                pw_hash = _DEMO_HASH_CACHE.get(pw)
                if pw_hash is None:
                    pw_hash = hash_password_sync(pw, rounds=10)
                    _DEMO_HASH_CACHE[pw] = pw_hash
                await conn.execute(
                    """
                    INSERT INTO users (id, email, name, role, password_hash)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (email) DO NOTHING
                    """,
                    account["id"],
                    account["email"],
                    account["name"],
                    account["role"],
                    pw_hash,
                )
                if account["role"] == "restaurant":
                    await conn.execute(
                        """
                        INSERT INTO restaurants (id, name, lat, lng)
                        VALUES ($1, $2, $3, $4)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        account["id"],
                        account["name"],
                        account["lat"],
                        account["lng"],
                    )
                elif account["role"] == "rider":
                    await conn.execute(
                        """
                        INSERT INTO riders (id, name, capacity, active_order_count)
                        VALUES ($1, $2, $3, 0)
                        ON CONFLICT (id) DO NOTHING
                        """,
                        account["id"],
                        account["name"],
                        account["capacity"],
                    )
    return {a["role"]: a["email"] for a in DEMO_ACCOUNTS}
