from __future__ import annotations

import asyncio

from tests.conftest import pay_order


async def test_concurrent_accept_same_offer_only_one_wins(make_client):
    client, app = await make_client()
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 180.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    await pay_order(client, order["id"], 180.0)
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

    # 10 concurrent accept requests for the exact same offer -> exactly 1 succeeds
    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for _ in range(10)
        ]
    )
    ok_count = sum(1 for r in results if r.status_code == 200)
    conflict_count = sum(1 for r in results if r.status_code == 409)
    assert ok_count == 1
    assert conflict_count == 9

    async with app.state.db_pool.acquire() as conn:
        active_cnt = await conn.fetchval("SELECT active_order_count FROM riders WHERE id = $1", rider["id"])
    assert active_cnt == 1


async def test_single_rider_capacity_2_under_5_concurrent_accepts(make_client):
    client, app = await make_client()
    actors = (
        await client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 2,
            },
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Create 5 READY orders
    order_ids: list[str] = []
    for i in range(5):
        o_resp = await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 150.0 + i},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        assert o_resp.status_code == 201, o_resp.text
        o = o_resp.json()
        order_ids.append(o["id"])
        wh = await pay_order(client, o["id"], 150.0 + i)
        assert wh.status_code == 200, wh.text
        acc_r = await client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "ACCEPTED"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        assert acc_r.status_code == 200, acc_r.text
        rdy_r = await client.post(
            f"/api/orders/{o['id']}/status",
            json={"status": "READY"},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        assert rdy_r.status_code == 200, rdy_r.text

    # Wait until the single rider receives all 5 PENDING offers
    offers = []
    for _ in range(50):
        res = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        offers = res.json()["offers"]
        if len(offers) == 5:
            break
        await asyncio.sleep(0.1)
    if len(offers) != 5:
        async with app.state.db_pool.acquire() as conn:
            db_orders = [dict(r) for r in await conn.fetch("SELECT id, status, assigned_rider_id FROM orders")]
            db_offers = [dict(r) for r in await conn.fetch("SELECT id, order_id, rider_id, status FROM dispatch_offers")]
        q_len = await app.state.redis.llen("dispatch:queue")
        rq_len = await app.state.redis.zcard("dispatch:retry_queue")
        raise AssertionError(
            f"Expected 5 offers, got {len(offers)}: offers={offers}, q_len={q_len}, "
            f"rq_len={rq_len}, db_orders={db_orders}, db_offers={db_offers}"
        )

    # Concurrently accept all 5 offers -> max 2 succeed, 3 rejected with 409 RIDER_AT_CAPACITY
    accept_responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for offer in offers
        ]
    )
    succeeded = [r for r in accept_responses if r.status_code == 200]
    rejected = [r for r in accept_responses if r.status_code == 409]
    assert len(succeeded) == 2, [r.text for r in accept_responses]
    assert len(rejected) == 3
    assert all(r.json()["error"]["code"] == "RIDER_AT_CAPACITY" for r in rejected)

    async with app.state.db_pool.acquire() as conn:
        active_cnt = await conn.fetchval("SELECT active_order_count FROM riders WHERE id = $1", rider["id"])
        assigned_orders = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE assigned_rider_id = $1", rider["id"]
        )
    assert active_cnt == 2
    assert assigned_orders == 2


async def test_offer_timeout_rejects_late_accept_and_moves_to_next_rider(make_client):
    # Use a short TTL (1.5s) to exercise real timeout expiry & automatic failover cleanly
    client, app = await make_client(
        {
            "OFFER_TTL_SECONDS": "1.5",
            "DISPATCH_REAPER_INTERVAL_SECONDS": "0.2",
        }
    )
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider1 = actors["riders"][0]
    rider2 = actors["riders"][1]

    async with app.state.db_pool.acquire() as conn:
        rest_row = await conn.fetchrow("SELECT lat, lng FROM restaurants WHERE id = $1", rest["id"])
    rest_lat, rest_lng = float(rest_row["lat"]), float(rest_row["lng"])

    # Rider 1 is closest (0.1 km), Rider 2 is second closest (0.8 km)
    await client.post(
        f"/api/riders/{rider1['id']}/location",
        json={"lat": rest_lat + 0.001, "lng": rest_lng},
        headers={"Authorization": f"Bearer {rider1['token']}"},
    )
    await client.post(
        f"/api/riders/{rider2['id']}/location",
        json={"lat": rest_lat + 0.008, "lng": rest_lng},
        headers={"Authorization": f"Bearer {rider2['token']}"},
    )

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 260.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    await pay_order(client, order["id"], 260.0)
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

    # Rider 1 receives initial offer
    offer1_id = None
    for _ in range(30):
        res = await client.get(
            f"/api/riders/{rider1['id']}/offers",
            headers={"Authorization": f"Bearer {rider1['token']}"},
        )
        if res.json()["offers"]:
            offer1_id = res.json()["offers"][0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert offer1_id is not None

    # Wait past the offer TTL
    await asyncio.sleep(1.8)

    # Rider 1 attempts to accept AFTER timeout -> MUST fail with 409 OFFER_EXPIRED
    late_accept = await client.post(
        f"/api/riders/{rider1['id']}/offers/{offer1_id}/accept",
        headers={"Authorization": f"Bearer {rider1['token']}"},
    )
    assert late_accept.status_code == 409
    assert late_accept.json()["error"]["code"] == "OFFER_EXPIRED"

    # Order moves automatically to Rider 2
    offer2_id = None
    for _ in range(30):
        res = await client.get(
            f"/api/riders/{rider2['id']}/offers",
            headers={"Authorization": f"Bearer {rider2['token']}"},
        )
        if res.json()["offers"]:
            offer2_id = res.json()["offers"][0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert offer2_id is not None

    accept2 = await client.post(
        f"/api/riders/{rider2['id']}/offers/{offer2_id}/accept",
        headers={"Authorization": f"Bearer {rider2['token']}"},
    )
    assert accept2.status_code == 200

    order_final = (
        await client.get(
            f"/api/orders/{order['id']}",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    assert order_final["assigned_rider_id"] == rider2["id"]
