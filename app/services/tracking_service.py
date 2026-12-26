from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

TRACK_CHANNEL_PREFIX = "order:track:"


class TrackingBroadcaster:
    """Multiplexes one shared Redis PSUBSCRIBE connection across all active SSE tracking clients."""

    def __init__(self, redis_url: str) -> None:
        self._redis_url = redis_url
        self._subscribers: dict[str, set[asyncio.Queue[str]]] = defaultdict(set)
        self._stop_event = asyncio.Event()
        self._ready_event = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._stop_event.clear()
        self._ready_event.clear()
        self._task = asyncio.create_task(self._listener_loop(), name="sse-pubsub-broadcaster")
        try:
            await asyncio.wait_for(self._ready_event.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            logger.warning("TrackingBroadcaster did not become ready within 5s; continuing in background")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        self._subscribers.clear()

    def subscribe(self, order_id: str) -> asyncio.Queue[str]:
        q: asyncio.Queue[str] = asyncio.Queue(maxsize=256)
        self._subscribers[order_id].add(q)
        return q

    def unsubscribe(self, order_id: str, q: asyncio.Queue[str]) -> None:
        queues = self._subscribers.get(order_id)
        if not queues:
            return
        queues.discard(q)
        if not queues:
            self._subscribers.pop(order_id, None)

    def active_subscriber_count(self) -> int:
        return sum(len(qs) for qs in self._subscribers.values())

    def _dispatch_message(self, channel: str, data: object) -> None:
        if not channel.startswith(TRACK_CHANNEL_PREFIX):
            return
        order_id = channel[len(TRACK_CHANNEL_PREFIX) :]
        queues = self._subscribers.get(order_id)
        if not queues:
            return

        payload = data if isinstance(data, str) else json.dumps(data)
        for q in list(queues):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass

    async def _listener_loop(self) -> None:
        while not self._stop_event.is_set():
            client: aioredis.Redis | None = None
            pubsub = None
            try:
                client = aioredis.from_url(
                    self._redis_url,
                    encoding="utf-8",
                    decode_responses=True,
                    max_connections=2,
                    socket_timeout=None,
                    socket_connect_timeout=5.0,
                    health_check_interval=30,
                )
                pubsub = client.pubsub()
                await pubsub.psubscribe(f"{TRACK_CHANNEL_PREFIX}*")
                self._ready_event.set()
                logger.info("SSE TrackingBroadcaster subscribed to %s*", TRACK_CHANNEL_PREFIX)

                while not self._stop_event.is_set():
                    msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if msg and msg.get("type") == "pmessage":
                        self._dispatch_message(str(msg.get("channel", "")), msg.get("data"))
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("TrackingBroadcaster reconnecting after error: %s", exc)
                await asyncio.sleep(0.5)
            finally:
                if pubsub is not None:
                    try:
                        await pubsub.punsubscribe(f"{TRACK_CHANNEL_PREFIX}*")
                    except Exception:
                        pass
                    try:
                        await pubsub.aclose()
                    except Exception:
                        pass
                if client is not None:
                    try:
                        await client.aclose()
                    except Exception:
                        pass
