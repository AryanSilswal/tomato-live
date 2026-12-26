from __future__ import annotations

import asyncio
import logging
import uuid

import asyncpg
import redis.asyncio as aioredis
from redis.exceptions import TimeoutError as RedisTimeoutError

from app.core.config import get_settings
from app.services.dispatch_service import (
    dispatch_single_order,
    expire_overdue_offers,
    flush_due_retries,
    reap_offline_riders,
)

logger = logging.getLogger(__name__)


class DispatchWorkerManager:
    """Manages lifecycle of async background workers inside FastAPI lifespan."""

    def __init__(self, pool: asyncpg.Pool, redis: aioredis.Redis) -> None:
        self.pool = pool
        self.redis = redis
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._dispatch_consumer_loop(), name="dispatch-consumer"),
            asyncio.create_task(self._offer_timeout_reaper_loop(), name="offer-timeout-reaper"),
            asyncio.create_task(self._offline_rider_reaper_loop(), name="offline-rider-reaper"),
        ]
        logger.info("Started %d background dispatch worker tasks", len(self._tasks))

    async def stop(self) -> None:
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("Stopped background dispatch worker tasks")

    async def _dispatch_consumer_loop(self) -> None:
        dispatch_sem = asyncio.Semaphore(4)
        in_flight: set[asyncio.Task] = set()

        async def _run_one(oid: uuid.UUID) -> None:
            try:
                await dispatch_single_order(self.pool, self.redis, oid)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Error dispatching order %s", oid, exc_info=exc)
            finally:
                dispatch_sem.release()

        try:
            while not self._stop_event.is_set():
                await dispatch_sem.acquire()
                acquired = True
                try:
                    item = await self.redis.blpop("dispatch:queue", timeout=1)
                    if not item:
                        dispatch_sem.release()
                        acquired = False
                        continue
                    _, order_id_str = item
                    try:
                        order_id = uuid.UUID(order_id_str)
                    except ValueError:
                        dispatch_sem.release()
                        acquired = False
                        logger.warning("Ignoring malformed order_id on dispatch:queue: %r", order_id_str)
                        continue

                    task = asyncio.create_task(_run_one(order_id))
                    in_flight.add(task)
                    task.add_done_callback(in_flight.discard)
                    acquired = False
                except asyncio.CancelledError:
                    if acquired:
                        dispatch_sem.release()
                    break
                except RedisTimeoutError:
                    if acquired:
                        dispatch_sem.release()
                    continue
                except Exception as exc:
                    if acquired:
                        dispatch_sem.release()
                    logger.exception("Error in dispatch consumer loop", exc_info=exc)
                    await asyncio.sleep(0.5)
        finally:
            for t in list(in_flight):
                t.cancel()
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)

    async def _offer_timeout_reaper_loop(self) -> None:
        settings = get_settings()
        interval = max(0.2, settings.dispatch_reaper_interval_seconds)
        while not self._stop_event.is_set():
            try:
                await expire_overdue_offers(self.pool, self.redis)
                await flush_due_retries(self.redis)
            except asyncio.CancelledError:
                break
            except RedisTimeoutError:
                continue
            except Exception as exc:
                logger.exception("Error in offer timeout reaper loop", exc_info=exc)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue

    async def _offline_rider_reaper_loop(self) -> None:
        settings = get_settings()
        interval = max(0.1, settings.offline_reaper_interval_seconds)
        while not self._stop_event.is_set():
            try:
                await reap_offline_riders(self.redis, settings.rider_offline_seconds)
            except asyncio.CancelledError:
                break
            except RedisTimeoutError:
                continue
            except Exception as exc:
                logger.exception("Error in offline rider reaper loop", exc_info=exc)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue
