from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api import auth, eval as eval_api, metrics, orders, payments, riders, support
from app.core.config import get_settings
from app.core.errors import register_exception_handlers
from app.core.rate_limit import SlidingWindowRateLimitMiddleware
from app.db.postgres import create_db_pool, run_migrations, seed_demo_accounts
from app.db.redis_client import create_redis_client
from app.services.tracking_service import TrackingBroadcaster
from app.workers.dispatch_worker import DispatchWorkerManager


def configure_logging() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    settings = get_settings()

    db_pool = await create_db_pool(settings.database_url)
    await run_migrations(db_pool)
    await seed_demo_accounts(db_pool)

    redis = await create_redis_client(settings.redis_url)
    broadcaster = TrackingBroadcaster(settings.redis_url)
    worker_manager = DispatchWorkerManager(db_pool, redis)

    app.state.db_pool = db_pool
    app.state.redis = redis
    app.state.broadcaster = broadcaster
    app.state.worker_manager = worker_manager

    await broadcaster.start()
    await worker_manager.start()
    try:
        yield
    finally:
        await worker_manager.stop()
        await broadcaster.stop()
        await redis.aclose()
        await db_pool.close()


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version="1.0.0",
        description=(
            "Tomato Live: Real-time food order dispatch, high-frequency rider GPS ingestion, "
            "SSE live tracking, signed payment webhooks, and tool-grounded AI support."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(SlidingWindowRateLimitMiddleware)
    register_exception_handlers(app)

    app.include_router(metrics.router)
    app.include_router(auth.router)
    app.include_router(eval_api.router)
    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(payments.router)
    app.include_router(support.router)

    return app


app = create_app()
