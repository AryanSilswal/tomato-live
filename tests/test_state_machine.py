from __future__ import annotations

import asyncio

from tests.conftest import pay_order


async def test_state_machine_legal_and_illegal_transitions(make_client):
    client, app = await make_client()
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Create order
    order_resp = await client.post(
        "/api/orders",
        json={"restaurant_id": rest["id"], "total": 320.0},
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "sm-1"},
    )
    order_id = order_resp.json()["id"]

    # Unpaid order cannot be ACCEPTED -> 409 PAYMENT_REQUIRED
    unpaid_accept = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert unpaid_accept.status_code == 409
    assert unpaid_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Illegal skip PLACED -> READY or PLACED -> DELIVERED -> 409
    for bad_status in ("READY", "PICKED_UP", "DELIVERED"):
        bad = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": bad_status},
            headers={"Authorization": f"Bearer {rest['token']}"},
        )
        assert bad.status_code == 409
        assert bad.json()["error"]["code"] == "ILLEGAL_STATE_TRANSITION"

    # Pay via webhook
    wh = await pay_order(client, order_id, 320.0)
    assert wh.status_code == 200

    # PLACED -> ACCEPTED
    acc = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert acc.status_code == 200
    assert acc.json()["status"] == "ACCEPTED"

    # Customer cannot cancel ACCEPTED order -> 403
    cust_cancel = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED", "reason": "changed mind"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert cust_cancel.status_code == 403

    # Illegal ACCEPTED -> DELIVERED -> 409
    skip_deliver = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert skip_deliver.status_code == 409
    assert skip_deliver.json()["error"]["code"] == "ILLEGAL_STATE_TRANSITION"

    # ACCEPTED -> READY (triggers async dispatch worker)
    ready = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"

    # Before rider accepts, READY -> PICKED_UP MUST fail with 409 RIDER_NOT_ASSIGNED
    unassigned_pickup = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert unassigned_pickup.status_code == 409
    assert unassigned_pickup.json()["error"]["code"] == "RIDER_NOT_ASSIGNED"

    # Poll for offer from async dispatch worker
    offer_id = None
    for _ in range(30):
        offers_resp = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        offers = offers_resp.json()["offers"]
        if offers:
            offer_id = offers[0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert offer_id is not None

    # Rider accepts offer
    accept_offer = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert accept_offer.status_code == 200

    # READY -> DELIVERED illegal -> 409
    skip_from_ready = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert skip_from_ready.status_code == 409
    assert skip_from_ready.json()["error"]["code"] == "ILLEGAL_STATE_TRANSITION"

    # READY -> PICKED_UP -> DELIVERED
    picked = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert picked.status_code == 200
    assert picked.json()["status"] == "PICKED_UP"

    delivered = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert delivered.status_code == 200
    assert delivered.json()["status"] == "DELIVERED"
    assert delivered.json()["eta_seconds"] == 0

    # Backwards DELIVERED -> CANCELLED -> 409
    after_delivered = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert after_delivered.status_code == 409
    assert after_delivered.json()["error"]["code"] == "ILLEGAL_STATE_TRANSITION"

    # Rider active_order_count decremented back to 0
    async with app.state.db_pool.acquire() as conn:
        active_cnt = await conn.fetchval("SELECT active_order_count FROM riders WHERE id = $1", rider["id"])
    assert active_cnt == 0


async def test_cancellation_by_customer_and_restaurant(client, seed_actors):
    actors = await seed_actors(riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    o1 = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 150.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()

    c1 = await client.post(
        f"/api/orders/{o1['id']}/status",
        json={"status": "CANCELLED", "reason": "Ordered wrong item"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert c1.status_code == 200
    assert c1.json()["status"] == "CANCELLED"
    assert c1.json()["cancellation_reason"] == "Ordered wrong item"

    # Restaurant can cancel an ACCEPTED order
    o2 = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 200.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    await pay_order(client, o2["id"], 200.0)
    await client.post(
        f"/api/orders/{o2['id']}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    c2 = await client.post(
        f"/api/orders/{o2['id']}/status",
        json={"status": "CANCELLED", "reason": "Out of stock"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    assert c2.status_code == 200
    assert c2.json()["status"] == "CANCELLED"
