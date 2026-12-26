from __future__ import annotations

import asyncio
import time

from tests.conftest import pay_order


async def test_ai_support_grounded_answers_and_delay_classification(make_client):
    client, app = await make_client(
        {
            "OFFER_TTL_SECONDS": "1.2",
            "DISPATCH_REAPER_INTERVAL_SECONDS": "0.2",
        }
    )
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Create order (unpaid -> PAYMENT_PENDING)
    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 299.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    order_id = order["id"]

    ask1 = await client.post(
        "/api/support/ask",
        json={"order_id": order_id, "question": "Where is my order and why is it late?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert ask1.status_code == 200, ask1.text
    d1 = ask1.json()
    assert d1["delay_reason"] == "PAYMENT_PENDING"
    assert d1["grounded"] is True
    assert "PLACED" in d1["answer"]
    assert set(d1["tool_calls"]) >= {
        "get_order_status",
        "get_rider_live_location_and_eta",
        "get_dispatch_and_delay_diagnostics",
    }

    # Pay and accept -> KITCHEN_PREP_DELAY
    await pay_order(client, order_id, 299.0)
    await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    ask2 = await client.post(
        "/api/support/ask",
        json={"order_id": order_id, "question": "Why is it late?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert ask2.status_code == 200
    assert ask2.json()["delay_reason"] == "KITCHEN_PREP_DELAY"
    assert "ACCEPTED" in ask2.json()["answer"]

    # Mark READY, accept offer, then simulate rider going offline >60s -> RIDER_OFFLINE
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
    await app.state.redis.zadd("riders:last_seen", {rider["id"]: time.time() - 75})

    ask3 = await client.post(
        "/api/support/ask",
        json={"order_id": order_id, "question": "Where is my order now?"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert ask3.status_code == 200
    assert ask3.json()["delay_reason"] == "RIDER_OFFLINE"
    assert "READY" in ask3.json()["answer"]

    # Customer cannot view ops delays (403); admin can view aggregated delay events
    forbidden_ops = await client.get(
        "/api/ops/delays",
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert forbidden_ops.status_code == 403

    admin_login = await client.post(
        "/api/auth/login",
        json={"email": "admin@tomato.live", "password": "tomato-admin-password"},
    )
    admin_token = admin_login.json()["access_token"]
    ops_resp = await client.get(
        "/api/ops/delays",
        headers={"Authorization": f"Bearer {admin_token}"},
    )
    assert ops_resp.status_code == 200
    ops_data = ops_resp.json()
    assert ops_data["summary"]["PAYMENT_PENDING"] >= 1
    assert ops_data["summary"]["KITCHEN_PREP_DELAY"] >= 1
    assert ops_data["summary"]["RIDER_OFFLINE"] >= 1
