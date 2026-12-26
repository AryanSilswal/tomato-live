from __future__ import annotations

import asyncio


async def test_order_creation_flexible_payloads_and_idempotency(client, seed_actors):
    actors = await seed_actors(riders=1, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    headers = {"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "idem-order-1"}

    payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Masala Dosa", "qty": 2, "price": 120.0}],
        "delivery_location": {"lat": 12.981, "lng": 77.601},
    }

    r1 = await client.post("/api/orders", json=payload, headers=headers)
    assert r1.status_code == 201, r1.text
    o1 = r1.json()
    assert o1["id"]
    assert o1["status"] == "PLACED"
    assert o1["payment_status"] == "PENDING"
    assert o1["total"] == 240.0

    # Replay exact same Idempotency-Key + payload -> exact same order
    r2 = await client.post("/api/orders", json=payload, headers=headers)
    assert r2.status_code == 201
    o2 = r2.json()
    assert o2["id"] == o1["id"]
    assert o2["total"] == o1["total"]

    # Reuse same Idempotency-Key with DIFFERENT payload -> 409 Conflict
    different_payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Idli Vada", "qty": 1, "price": 90.0}],
        "delivery_location": {"lat": 12.981, "lng": 77.601},
    }
    r3 = await client.post("/api/orders", json=different_payload, headers=headers)
    assert r3.status_code == 409
    assert r3.json()["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"


async def test_concurrent_20_requests_same_idempotency_key(make_client):
    client, app = await make_client()
    eval_resp = await client.post(
        "/api/eval/actors",
        json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
    )
    actors = eval_resp.json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    payload = {
        "restaurant_id": rest["id"],
        "total": 499.5,
    }
    headers = {
        "Authorization": f"Bearer {cust['token']}",
        "Idempotency-Key": "concurrent-burst-key-20",
    }

    responses = await asyncio.gather(
        *[client.post("/api/orders", json=payload, headers=headers) for _ in range(20)]
    )
    order_ids = {r.json()["id"] for r in responses}
    assert all(r.status_code == 201 for r in responses), [r.text for r in responses]
    assert len(order_ids) == 1

    async with app.state.db_pool.acquire() as conn:
        count = await conn.fetchval("SELECT COUNT(*) FROM orders WHERE customer_id = $1", cust["id"])
    assert count == 1
