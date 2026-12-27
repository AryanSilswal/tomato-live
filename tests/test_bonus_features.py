from __future__ import annotations

import asyncio

from tests.conftest import pay_order


async def test_bonus_1_route_batching_two_orders_one_rider(make_client):
    client, app = await make_client()
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust1, cust2 = actors["customers"][0], actors["customers"][1]

    async with app.state.db_pool.acquire() as conn:
        rest_row = await conn.fetchrow("SELECT lat, lng FROM restaurants WHERE id = $1", rest["id"])
    rest_lat, rest_lng = float(rest_row["lat"]), float(rest_row["lng"])

    # Rider is 0.2 km from restaurant
    await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": rest_lat + 0.001, "lng": rest_lng + 0.001},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Order 1 accepted by rider
    o1 = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest["id"],
                "total": 200.0,
                "delivery_location": {"lat": rest_lat + 0.015, "lng": rest_lng + 0.015},
            },
            headers={"Authorization": f"Bearer {cust1['token']}"},
        )
    ).json()
    await pay_order(client, o1["id"], 200.0)
    await client.post(
        f"/api/orders/{o1['id']}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    await client.post(
        f"/api/orders/{o1['id']}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )

    offer1 = None
    for _ in range(30):
        res = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        if res.json()["offers"]:
            offer1 = res.json()["offers"][0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert offer1 is not None
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer1}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Order 2 on a nearby route (< 2.5 km dropoff detour) -> batched onto same rider
    o2 = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest["id"],
                "total": 220.0,
                "delivery_location": {"lat": rest_lat + 0.017, "lng": rest_lng + 0.016},
            },
            headers={"Authorization": f"Bearer {cust2['token']}"},
        )
    ).json()
    await pay_order(client, o2["id"], 220.0)
    await client.post(
        f"/api/orders/{o2['id']}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    await client.post(
        f"/api/orders/{o2['id']}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )

    offer2 = None
    for _ in range(30):
        res = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        if res.json()["offers"]:
            offer2 = res.json()["offers"][0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert offer2 is not None

    accept2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer2}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert accept2.status_code == 200
    a2 = accept2.json()
    assert a2["is_batched"] is True
    assert a2["batch_id"] is not None

    o1_after = (
        await client.get(f"/api/orders/{o1['id']}", headers={"Authorization": f"Bearer {cust1['token']}"})
    ).json()
    o2_after = (
        await client.get(f"/api/orders/{o2['id']}", headers={"Authorization": f"Bearer {cust2['token']}"})
    ).json()
    assert o1_after["is_batched"] is True
    assert o2_after["is_batched"] is True
    assert o1_after["batch_id"] == o2_after["batch_id"]


async def test_bonus_2_surge_metrics_and_multiplier(make_client):
    client, app = await make_client()
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Create 4 READY orders competing for 1 rider -> demand/supply ratio = 4.0 -> surge > 1.0
    order_ids = []
    for i in range(4):
        o = (
            await client.post(
                "/api/orders",
                json={"restaurant_id": rest["id"], "total": 100.0 + i},
                headers={"Authorization": f"Bearer {cust['token']}"},
            )
        ).json()
        order_ids.append(o["id"])
        await pay_order(client, o["id"], 100.0 + i)
        await client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        await client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )

    await asyncio.sleep(0.5)
    surge_resp = await client.get("/api/metrics/surge?lat=12.9716&lng=77.5946")
    assert surge_resp.status_code == 200
    surge_data = surge_resp.json()
    assert surge_data["point_surge"]["surge_multiplier"] > 1.0
    assert surge_data["max_surge_multiplier"] > 1.0


async def test_bonus_2_stale_surge_zones_pruned(make_client):
    import json
    import time

    client, app = await make_client({"SURGE_ZONE_TTL_SECONDS": "60"})
    old_ts = int(time.time()) - 120
    stale_snapshot = {
        "cell": "10.00:20.00",
        "lat": 10.0,
        "lng": 20.0,
        "pending_ready_orders": 9,
        "free_online_riders": 0,
        "demand_supply_ratio": 9.0,
        "surge_multiplier": 2.5,
        "updated_at": old_ts,
    }
    await app.state.redis.hset("surge:zones", "10.00:20.00", json.dumps(stale_snapshot))

    resp = await client.get("/api/metrics/surge")
    assert resp.status_code == 200
    data = resp.json()
    assert data["active_zones"] == 0
    assert data["max_surge_multiplier"] == 1.0
    assert data["zones"] == []
    assert await app.state.redis.hexists("surge:zones", "10.00:20.00") is False


async def test_bonus_3_sliding_window_rate_limiter_429(make_client):
    client, _app = await make_client({"RATE_LIMIT_SUPPORT_PER_MIN": "3"})
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 150.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()

    for i in range(3):
        ok = await client.post(
            "/api/support/ask",
            json={"order_id": order["id"], "question": "Where is my order?"},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        assert ok.status_code == 200, ok.text
        assert ok.headers["X-RateLimit-Limit"] == "3"
        assert ok.headers["X-RateLimit-Remaining"] == str(2 - i)

    blocked = await client.post(
        "/api/support/ask",
        json={"order_id": order["id"], "question": "Where is my order?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert blocked.status_code == 429
    assert blocked.headers["X-RateLimit-Limit"] == "3"
    assert blocked.headers["X-RateLimit-Remaining"] == "0"
    assert int(blocked.headers["Retry-After"]) >= 1
    assert blocked.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"

    # Exempt paths (/health and /api/eval/actors) never get rate limited
    for _ in range(5):
        assert (await client.get("/health")).status_code == 200
