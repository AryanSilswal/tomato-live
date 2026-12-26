#!/usr/bin/env python3
"""Tomato Live City Load Simulator (G2).

Simulates concurrent customers, restaurants, signed payment webhooks, and moving riders
pinging GPS every 5 seconds while verifying zero double assignments and zero capacity violations.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field

import httpx


def sign_webhook(body_bytes: bytes, secret: str) -> str:
    ts = int(time.time())
    signed_payload = f"{ts}.".encode("utf-8") + body_bytes
    sig = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


@dataclass
class SimulationMetrics:
    orders_created: int = 0
    orders_paid: int = 0
    orders_ready: int = 0
    orders_delivered: int = 0
    offers_accepted: int = 0
    location_pings_sent: int = 0
    capacity_conflicts_rejected: int = 0
    double_assign_conflicts_rejected: int = 0
    batched_orders: int = 0
    rider_active_now: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    rider_peak_active: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    order_assigned_riders: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))
    capacity_violations: list[str] = field(default_factory=list)
    double_assignments: list[str] = field(default_factory=list)


async def run_simulation(args: argparse.Namespace) -> int:
    webhook_secret = args.webhook_secret or os.environ.get("PAYMENT_WEBHOOK_SECRET", "")
    if not webhook_secret:
        print(
            "ERROR: Provide --webhook-secret or set PAYMENT_WEBHOOK_SECRET in your environment.",
            file=sys.stderr,
        )
        return 2

    limits = httpx.Limits(max_connections=120, max_keepalive_connections=60, keepalive_expiry=20.0)
    timeout = httpx.Timeout(45.0, connect=15.0)

    async def req_with_retry(
        client: httpx.AsyncClient,
        method: str,
        url: str,
        *,
        attempts: int = 4,
        **kwargs,
    ) -> httpx.Response:
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                resp = await client.request(method, url, **kwargs)
                if resp.status_code in (502, 503, 504) and attempt + 1 < attempts:
                    await asyncio.sleep(0.25 * (attempt + 1))
                    continue
                return resp
            except httpx.HTTPError as exc:
                last_exc = exc
                if attempt + 1 >= attempts:
                    raise
                await asyncio.sleep(0.25 * (attempt + 1))
        assert last_exc is not None
        raise last_exc

    async with httpx.AsyncClient(base_url=args.base_url.rstrip("/"), limits=limits, timeout=timeout) as client:
        health = await client.get("/health")
        if health.status_code != 200:
            print(f"ERROR: /health returned {health.status_code}: {health.text}", file=sys.stderr)
            return 2

        print(
            f"[1/4] Seeding {args.riders} riders (capacity={args.capacity}), "
            f"{args.restaurants} restaurants, {args.customers} customers..."
        )
        eval_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": args.riders,
                "restaurants": args.restaurants,
                "customers": args.customers,
                "near": {"lat": args.lat, "lng": args.lng},
                "rider_capacity": args.capacity,
            },
        )
        if eval_resp.status_code != 200:
            print(f"ERROR: /api/eval/actors failed ({eval_resp.status_code}): {eval_resp.text}", file=sys.stderr)
            return 2
        actors = eval_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        metrics = SimulationMetrics()
        metrics_lock = asyncio.Lock()
        stop_riders = asyncio.Event()
        order_meta: dict[str, dict] = {}

        async def rider_worker(rider: dict, idx: int) -> None:
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            lat = args.lat + random.uniform(-0.015, 0.015)
            lng = args.lng + random.uniform(-0.015, 0.015)
            active_queue: list[str] = []
            last_ping_at = 0.0

            while not stop_riders.is_set() or active_queue:
                try:
                    now = time.monotonic()
                    if now - last_ping_at >= args.ping_interval:
                        lat += random.uniform(-0.0012, 0.0012)
                        lng += random.uniform(-0.0012, 0.0012)
                        try:
                            resp = await client.post(
                                f"/api/riders/{rid}/location",
                                json={"lat": round(lat, 6), "lng": round(lng, 6), "speed_kmh": 26.0},
                                headers=headers,
                            )
                            if resp.status_code == 200:
                                metrics.location_pings_sent += 1
                        except httpx.HTTPError:
                            pass
                        last_ping_at = now

                    if not stop_riders.is_set() and len(active_queue) < args.capacity:
                        try:
                            offers_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                        except httpx.HTTPError:
                            offers_resp = None
                        if offers_resp is not None and offers_resp.status_code == 200:
                            for offer in offers_resp.json().get("offers", []):
                                offer_id = offer["offer_id"]
                                order_id = offer["order_id"]
                                try:
                                    acc = await req_with_retry(
                                        client,
                                        "POST",
                                        f"/api/riders/{rid}/offers/{offer_id}/accept",
                                        attempts=2,
                                        headers=headers,
                                    )
                                except httpx.HTTPError:
                                    continue
                                if acc.status_code == 200:
                                    acc_data = acc.json()
                                    async with metrics_lock:
                                        metrics.offers_accepted += 1
                                        if acc_data.get("is_batched"):
                                            metrics.batched_orders += 1
                                        metrics.order_assigned_riders[order_id].append(rid)
                                        if len(metrics.order_assigned_riders[order_id]) > 1:
                                            metrics.double_assignments.append(order_id)
                                        metrics.rider_active_now[rid].add(order_id)
                                        cnt = len(metrics.rider_active_now[rid])
                                        if cnt > metrics.rider_peak_active[rid]:
                                            metrics.rider_peak_active[rid] = cnt
                                        if cnt > args.capacity:
                                            metrics.capacity_violations.append(
                                                f"rider={rid} active={cnt} cap={args.capacity}"
                                            )
                                    active_queue.append(order_id)
                                elif acc.status_code == 409:
                                    code = acc.json().get("error", {}).get("code", "")
                                    if code == "RIDER_AT_CAPACITY":
                                        metrics.capacity_conflicts_rejected += 1
                                    elif code == "ORDER_ALREADY_ASSIGNED":
                                        metrics.double_assign_conflicts_rejected += 1

                    # Advance one active order at a time through PICKED_UP -> DELIVERED
                    if active_queue:
                        target_oid = active_queue.pop(0)
                        await asyncio.sleep(random.uniform(0.08, 0.25))
                        try:
                            pick_resp = await req_with_retry(
                                client,
                                "POST",
                                f"/api/orders/{target_oid}/status",
                                json={"status": "PICKED_UP"},
                                headers=headers,
                            )
                            if pick_resp.status_code == 200:
                                await asyncio.sleep(random.uniform(0.08, 0.25))
                                deliv_resp = await req_with_retry(
                                    client,
                                    "POST",
                                    f"/api/orders/{target_oid}/status",
                                    json={"status": "DELIVERED"},
                                    headers=headers,
                                )
                                if deliv_resp.status_code == 200:
                                    async with metrics_lock:
                                        metrics.orders_delivered += 1
                                        metrics.rider_active_now[rid].discard(target_oid)
                                else:
                                    active_queue.append(target_oid)
                            elif pick_resp.status_code not in (409, 404):
                                active_queue.append(target_oid)
                        except httpx.HTTPError:
                            active_queue.append(target_oid)
                except Exception as exc:
                    print(f"WARN rider_worker[{idx}] error: {exc}", file=sys.stderr)

                await asyncio.sleep(0.05 if (stop_riders.is_set() or active_queue) else (2.0 + (idx % 5) * 0.2))

        print(f"[2/4] Starting {len(riders)} moving rider workers (ping every {args.ping_interval}s)...")
        rider_tasks = [asyncio.create_task(rider_worker(r, i)) for i, r in enumerate(riders)]

        order_sem = asyncio.Semaphore(args.concurrency)

        async def create_and_ready_order(idx: int) -> None:
            async with order_sem:
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                total = round(150.0 + (idx % 7) * 45.0, 2)
                deliv_lat = args.lat + random.uniform(-0.02, 0.02)
                deliv_lng = args.lng + random.uniform(-0.02, 0.02)

                create_resp = await req_with_retry(
                    client,
                    "POST",
                    "/api/orders",
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": f"Combo #{idx}", "qty": 1, "price": total}],
                        "delivery_location": {"lat": round(deliv_lat, 6), "lng": round(deliv_lng, 6)},
                    },
                    headers={
                        "Authorization": f"Bearer {cust['token']}",
                        "Idempotency-Key": f"sim-order-{idx}-{int(time.time())}",
                    },
                )
                assert create_resp.status_code == 201, create_resp.text
                order_data = create_resp.json()
                oid = order_data["id"]
                metrics.orders_created += 1

                wh_body = json.dumps(
                    {
                        "id": f"sim_evt_{oid}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": total},
                    }
                ).encode("utf-8")
                wh_resp = await req_with_retry(
                    client,
                    "POST",
                    "/api/payments/webhook",
                    content=wh_body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Signature": sign_webhook(wh_body, webhook_secret),
                    },
                )
                assert wh_resp.status_code == 200, wh_resp.text
                metrics.orders_paid += 1

                rest_headers = {"Authorization": f"Bearer {rest['token']}"}
                acc_resp = await req_with_retry(
                    client,
                    "POST",
                    f"/api/orders/{oid}/status",
                    json={"status": "ACCEPTED"},
                    headers=rest_headers,
                )
                assert acc_resp.status_code == 200, acc_resp.text

                ready_resp = await req_with_retry(
                    client,
                    "POST",
                    f"/api/orders/{oid}/status",
                    json={"status": "READY"},
                    headers=rest_headers,
                )
                assert ready_resp.status_code == 200, ready_resp.text
                metrics.orders_ready += 1
                order_meta[oid] = {"cust_token": cust["token"]}

        t0 = time.monotonic()
        print(f"[3/4] Creating, paying, and readying {args.orders} orders concurrently...")
        await asyncio.gather(*[create_and_ready_order(i) for i in range(args.orders)])
        create_elapsed = time.monotonic() - t0
        print(f"      All {args.orders} orders reached READY in {create_elapsed:.2f}s.")

        # Wait for all orders to finish delivery
        deadline = time.monotonic() + args.timeout
        while metrics.orders_delivered < args.orders and time.monotonic() < deadline:
            await asyncio.sleep(0.5)

        stop_riders.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)
        total_elapsed = time.monotonic() - t0

        # Final audit against GET /api/orders/:id for all orders
        print("[4/4] Auditing final order states via GET /api/orders/:id...")
        audit_sem = asyncio.Semaphore(args.concurrency)
        undelivered = []
        missing_rider = []
        surge_values = []

        async def audit_order(oid: str, meta: dict) -> None:
            async with audit_sem:
                try:
                    r = await req_with_retry(
                        client,
                        "GET",
                        f"/api/orders/{oid}",
                        headers={"Authorization": f"Bearer {meta['cust_token']}"},
                    )
                except httpx.HTTPError:
                    undelivered.append(f"{oid}:HTTP_ERROR")
                    return
                if r.status_code != 200:
                    undelivered.append(oid)
                    return
                od = r.json()
                if od["status"] != "DELIVERED":
                    undelivered.append(f"{oid}:{od['status']}")
                if not od.get("assigned_rider_id"):
                    missing_rider.append(oid)
                surge_values.append(float(od.get("surge_multiplier", 1.0)))

        await asyncio.gather(*[audit_order(oid, m) for oid, m in order_meta.items()])
        surge_summary = (await client.get("/api/metrics/surge")).json()

    max_peak_cap = max(metrics.rider_peak_active.values(), default=0)
    print("\n=== TOMATO LIVE SIMULATION REPORT ===")
    print(f"Target URL                 : {args.base_url}")
    print(f"Total elapsed              : {total_elapsed:.2f}s")
    print(f"Orders created/paid/ready  : {metrics.orders_created}/{metrics.orders_paid}/{metrics.orders_ready}")
    print(f"Orders delivered           : {metrics.orders_delivered}/{args.orders}")
    print(f"Rider GPS pings sent       : {metrics.location_pings_sent}")
    print(f"Batched orders             : {metrics.batched_orders}")
    print(f"Peak active orders/rider   : {max_peak_cap} (limit={args.capacity})")
    print(f"Max surge multiplier seen  : {max(surge_values, default=1.0):.2f}x (active zones={surge_summary.get('active_zones', 0)})")
    print(f"Double assignments         : {len(metrics.double_assignments)}")
    print(f"Capacity violations        : {len(metrics.capacity_violations)}")
    print(f"Undelivered orders         : {len(undelivered)}")
    print("=====================================")

    if metrics.double_assignments or metrics.capacity_violations or undelivered or missing_rider:
        if undelivered:
            print(f"FAIL undelivered sample: {undelivered[:5]}", file=sys.stderr)
        if missing_rider:
            print(f"FAIL missing rider sample: {missing_rider[:5]}", file=sys.stderr)
        return 1

    print("PASS: Zero double assignments, zero capacity violations, 100% delivered.")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Tomato Live City Load Simulator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000", help="Running API base URL")
    parser.add_argument("--orders", type=int, default=300, help="Total orders to simulate (200-300)")
    parser.add_argument("--riders", type=int, default=100, help="Concurrent moving riders")
    parser.add_argument("--restaurants", type=int, default=15, help="Restaurants to seed")
    parser.add_argument("--customers", type=int, default=60, help="Customers to seed")
    parser.add_argument("--capacity", type=int, default=2, help="Per-rider max concurrent capacity")
    parser.add_argument("--lat", type=float, default=12.9716, help="City center latitude")
    parser.add_argument("--lng", type=float, default=77.5946, help="City center longitude")
    parser.add_argument("--ping-interval", type=float, default=5.0, help="Rider GPS ping interval in seconds")
    parser.add_argument("--concurrency", type=int, default=30, help="Max concurrent order creation requests")
    parser.add_argument("--timeout", type=float, default=120.0, help="Max wait seconds for deliveries")
    parser.add_argument("--webhook-secret", default="", help="HMAC webhook secret (or PAYMENT_WEBHOOK_SECRET env)")
    return parser.parse_args()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run_simulation(parse_args())))
