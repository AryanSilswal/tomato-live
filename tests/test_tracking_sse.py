from __future__ import annotations

import asyncio
import json

from tests.conftest import pay_order


async def test_sse_live_tracking_snapshot_status_and_eta_updates(make_client):
    client, app = await make_client()
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider = actors["riders"][0]

    async with app.state.db_pool.acquire() as conn:
        rest_row = await conn.fetchrow("SELECT lat, lng FROM restaurants WHERE id = $1", rest["id"])
    rest_lat, rest_lng = float(rest_row["lat"]), float(rest_row["lng"])

    order = (
        await client.post(
            "/api/orders",
            json={
                "restaurant_id": rest["id"],
                "total": 410.0,
                "delivery_location": {"lat": rest_lat + 0.03, "lng": rest_lng + 0.03},
            },
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    order_id = order["id"]

    await pay_order(client, order_id, 410.0)
    await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )

    offer_id = None
    for _ in range(30):
        res = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        if res.json()["offers"]:
            offer_id = res.json()["offers"][0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert offer_id is not None

    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    async def drive_rider_movement() -> None:
        await asyncio.sleep(0.2)
        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": rest_lat + 0.01, "lng": rest_lng + 0.01, "speed_kmh": 28.0},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        await asyncio.sleep(0.15)
        await client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": rest_lat + 0.025, "lng": rest_lng + 0.025, "speed_kmh": 30.0},
            headers={"Authorization": f"Bearer {rider['token']}"},
        )

    driver_task = asyncio.create_task(drive_rider_movement())

    events: list[dict] = []
    async with client.stream(
        "GET",
        f"/api/orders/{order_id}/track?token={cust['token']}&max_events=3",
    ) as stream_resp:
        assert stream_resp.status_code == 200
        assert "text/event-stream" in stream_resp.headers["content-type"]
        async for line in stream_resp.aiter_lines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))

    await driver_task

    assert len(events) == 3
    assert events[0]["event"] == "SNAPSHOT"
    assert events[0]["status"] == "PICKED_UP"
    assert events[1]["event"] == "RIDER_LOCATION"
    assert events[2]["event"] == "RIDER_LOCATION"
    # Rider moved closer to drop-off so ETA must decrease
    assert events[2]["eta_seconds"] < events[1]["eta_seconds"]
    assert events[2]["rider_location"]["lat"] > events[1]["rider_location"]["lat"]

    # GET /api/orders/:id also reflects latest live rider location & ETA
    latest_order = (
        await client.get(
            f"/api/orders/{order_id}",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    assert latest_order["rider_location"]["lat"] == events[2]["rider_location"]["lat"]
    assert latest_order["eta_seconds"] == events[2]["eta_seconds"]


async def test_sse_multiplexed_fanout_to_multiple_subscribers(make_client):
    client, app = await make_client()
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 200.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    order_id = order["id"]

    async def listen_two_events() -> list[dict]:
        items: list[dict] = []
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track?max_events=2",
            headers={"Authorization": f"Bearer {cust['token']}"},
        ) as resp:
            assert resp.status_code == 200
            async for line in resp.aiter_lines():
                if line.startswith("data: "):
                    items.append(json.loads(line[6:]))
        return items

    async def trigger_payment() -> None:
        await asyncio.sleep(0.25)
        wh = await pay_order(client, order_id, 200.0)
        assert wh.status_code == 200

    results = await asyncio.gather(
        listen_two_events(),
        listen_two_events(),
        listen_two_events(),
        trigger_payment(),
    )
    for stream_events in results[:3]:
        assert len(stream_events) == 2
        assert stream_events[0]["event"] == "SNAPSHOT"
        assert stream_events[1]["event"] == "PAYMENT_UPDATED"
    assert app.state.broadcaster.active_subscriber_count() == 0
