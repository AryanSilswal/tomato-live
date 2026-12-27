from __future__ import annotations

import json
import time
import uuid

from tests.conftest import sign_webhook


async def test_webhook_hmac_verification_and_replay_protection(client, seed_actors):
    actors = await seed_actors(riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    order = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": rest["id"], "total": 350.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    order_id = order["id"]

    payload = {
        "id": "evt_valid_001",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 350.0},
    }
    raw_body = json.dumps(payload).encode("utf-8")

    # 1. Missing X-Signature -> 401
    missing_sig = await client.post("/api/payments/webhook", content=raw_body)
    assert missing_sig.status_code == 401
    assert missing_sig.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 2. Forged signature -> 401
    bad_sig = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": f"t={int(time.time())},v1={'0' * 64}"},
    )
    assert bad_sig.status_code == 401
    assert bad_sig.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # 3. Tampered body after signing -> 401
    valid_sig = sign_webhook(raw_body)
    tampered = json.dumps({**payload, "data": {"order_id": order_id, "amount": 1.0}}).encode("utf-8")
    tampered_resp = await client.post(
        "/api/payments/webhook",
        content=tampered,
        headers={"X-Signature": valid_sig},
    )
    assert tampered_resp.status_code == 401

    # 4. Stale timestamp (> 300s) -> 401 STALE_WEBHOOK_TIMESTAMP
    stale_ts = int(time.time()) - 400
    stale_sig = sign_webhook(raw_body, ts=stale_ts)
    stale_resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": stale_sig},
    )
    assert stale_resp.status_code == 401
    assert stale_resp.json()["error"]["code"] == "STALE_WEBHOOK_TIMESTAMP"

    # 5. Valid signature succeeds -> PAID
    ok_resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": valid_sig},
    )
    assert ok_resp.status_code == 200, ok_resp.text
    assert ok_resp.json()["payment_status"] == "PAID"

    order_after = (
        await client.get(
            f"/api/orders/{order_id}",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    assert order_after["payment_status"] == "PAID"

    # 6. Replayed event_id -> rejected with 409 WEBHOOK_REPLAYED
    replay_sig = sign_webhook(raw_body)
    replay_resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"X-Signature": replay_sig},
    )
    assert replay_resp.status_code == 409
    assert replay_resp.json()["error"]["code"] == "WEBHOOK_REPLAYED"

    # 7. Valid signed webhook for non-existent order -> 404 ORDER_NOT_FOUND (not 500 FK error)
    missing_payload = json.dumps(
        {
            "id": "evt_missing_order_001",
            "type": "payment.succeeded",
            "data": {"order_id": str(uuid.uuid4()), "amount": 100.0},
        }
    ).encode("utf-8")
    missing_resp = await client.post(
        "/api/payments/webhook",
        content=missing_payload,
        headers={"X-Signature": sign_webhook(missing_payload)},
    )
    assert missing_resp.status_code == 404, missing_resp.text
    assert missing_resp.json()["error"]["code"] == "ORDER_NOT_FOUND"
