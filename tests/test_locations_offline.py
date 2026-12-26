from __future__ import annotations

import asyncio
import time

from tests.conftest import pay_order


async def test_rider_location_ping_nearest_selection_and_60s_offline(make_client):
    client, app = await make_client({"OFFLINE_REAPER_INTERVAL_SECONDS": "0.5"})
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider_near = actors["riders"][0]
    rider_far = actors["riders"][1]

    # Fetch restaurant exact coordinates
    async with app.state.db_pool.acquire() as conn:
        rest_row = await conn.fetchrow("SELECT lat, lng FROM restaurants WHERE id = $1", rest["id"])
    rest_lat, rest_lng = float(rest_row["lat"]), float(rest_row["lng"])

    # Place rider_near at 0.1 km from restaurant and rider_far at 2.5 km away
    await client.post(
        f"/api/riders/{rider_near['id']}/location",
        json={"lat": rest_lat + 0.001, "lng": rest_lng + 0.001, "speed_kmh": 24.0},
        headers={"Authorization": f"Bearer {rider_near['token']}"},
    )
    await client.post(
        f"/api/riders/{rider_far['id']}/location",
        json={"lat": rest_lat + 0.022, "lng": rest_lng + 0.022, "speed_kmh": 20.0},
        headers={"Authorization": f"Bearer {rider_far['token']}"},
    )

    # Simulate rider_near going silent for 65 seconds (> 60s threshold)
    await app.state.redis.zadd("riders:last_seen", {rider_near["id"]: time.time() - 65})

    # Wait for offline reaper sweep to remove stale rider from riders:geo
    await asyncio.sleep(0.8)
    geo_pos = await app.state.redis.geopos("riders:geo", rider_near["id"])
    assert geo_pos == [None]

    # Place & ready order -> dispatch MUST skip offline rider_near and offer to online rider_far
    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 220.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    await pay_order(client, order["id"], 220.0)
    await client.post(
        f"/api/orders/{order['id']}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )

    far_offers = []
    for _ in range(30):
        resp = await client.get(
            f"/api/riders/{rider_far['id']}/offers",
            headers={"Authorization": f"Bearer {rider_far['token']}"},
        )
        far_offers = resp.json()["offers"]
        if far_offers:
            break
        await asyncio.sleep(0.1)

    assert len(far_offers) == 1
    assert far_offers[0]["order_id"] == order["id"]

    near_offers = (
        await client.get(
            f"/api/riders/{rider_near['id']}/offers",
            headers={"Authorization": f"Bearer {rider_near['token']}"},
        )
    ).json()["offers"]
    assert near_offers == []
