from __future__ import annotations

import pytest


def assert_error_envelope(body: dict, expected_code: str | None = None) -> None:
    assert "error" in body
    err = body["error"]
    assert isinstance(err["code"], str) and err["code"]
    assert isinstance(err["message"], str) and err["message"]
    assert "details" in err
    if expected_code is not None:
        assert err["code"] == expected_code


async def test_health_and_docs(client):
    root = await client.get("/")
    assert root.status_code == 200
    assert root.json()["service"] == "Tomato Live"
    assert root.json()["docs"] == "/docs"

    health = await client.get("/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "postgres": "up", "redis": "up"}

    docs = await client.get("/docs")
    assert docs.status_code == 200
    openapi = await client.get("/openapi.json")
    assert openapi.status_code == 200
    openapi_spec = openapi.json()
    paths = openapi_spec["paths"]
    assert "/api/orders" in paths
    assert "/api/orders/{order_id}/track" in paths
    assert "/api/payments/webhook" in paths
    assert "/api/support/ask" in paths

    # Verify HTTPBearer security scheme & security requirements on protected endpoints
    security_schemes = openapi_spec.get("components", {}).get("securitySchemes", {})
    assert "HTTPBearer" in security_schemes
    assert security_schemes["HTTPBearer"]["type"] == "http"
    assert security_schemes["HTTPBearer"]["scheme"] == "bearer"
    for route_path, method in (
        ("/api/auth/me", "get"),
        ("/api/orders", "post"),
        ("/api/orders/{order_id}/track", "get"),
    ):
        op = paths[route_path][method]
        assert op.get("security") == [{"HTTPBearer": []}]
        param_names = [p.get("name", "").lower() for p in op.get("parameters", [])]
        assert "authorization" not in param_names

    # Verify /api/payments/webhook documents JSON requestBody schema
    wh_op = paths["/api/payments/webhook"]["post"]
    wh_schema = wh_op["requestBody"]["content"]["application/json"]["schema"]
    assert set(wh_schema["properties"].keys()) >= {"id", "type", "data"}
    assert set(wh_schema["properties"]["data"]["properties"].keys()) >= {"order_id", "amount"}


async def test_register_login_and_demo_accounts(client):
    # Register customer
    reg = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "password": "securepassword123",
            "name": "Alice",
            "role": "customer",
        },
    )
    assert reg.status_code == 201, reg.text
    reg_data = reg.json()
    assert reg_data["access_token"]
    assert reg_data["token"] == reg_data["access_token"]
    assert reg_data["user"]["role"] == "customer"

    # Duplicate email -> 409 unified error
    dup = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@example.com",
            "password": "securepassword123",
            "name": "Alice",
            "role": "customer",
        },
    )
    assert dup.status_code == 409
    assert_error_envelope(dup.json(), "EMAIL_ALREADY_EXISTS")

    # Login
    login = await client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "securepassword123"},
    )
    assert login.status_code == 200
    token = login.json()["access_token"]

    me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json()["email"] == "alice@example.com"

    # Seeded demo accounts work out of the box
    for email, pw in [
        ("customer@tomato.live", "tomato-demo-password"),
        ("restaurant@tomato.live", "tomato-demo-password"),
        ("rider@tomato.live", "tomato-demo-password"),
        ("admin@tomato.live", "tomato-admin-password"),
    ]:
        r = await client.post("/api/auth/login", json={"email": email, "password": pw})
        assert r.status_code == 200, f"Demo login failed for {email}: {r.text}"


async def test_rbac_validation_and_error_format(client, seed_actors):
    actors = await seed_actors(riders=2, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rider1 = actors["riders"][0]
    rider2 = actors["riders"][1]

    # Unauthenticated request -> 401 unified envelope
    unauth = await client.post("/api/orders", json={"restaurant_id": actors["restaurants"][0]["id"], "total": 100})
    assert unauth.status_code == 401
    assert_error_envelope(unauth.json(), "UNAUTHORIZED")

    # Invalid token -> 401
    bad_tok = await client.get("/api/auth/me", headers={"Authorization": "Bearer not.a.jwt"})
    assert bad_tok.status_code == 401
    assert_error_envelope(bad_tok.json(), "INVALID_TOKEN")

    # Customer cannot update rider location -> 403
    wrong_role = await client.post(
        f"/api/riders/{rider1['id']}/location",
        json={"lat": 12.97, "lng": 77.59},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert wrong_role.status_code == 403
    assert_error_envelope(wrong_role.json(), "FORBIDDEN")

    # Rider 2 cannot update Rider 1's location -> 403
    wrong_rider = await client.post(
        f"/api/riders/{rider1['id']}/location",
        json={"lat": 12.97, "lng": 77.59},
        headers={"Authorization": f"Bearer {rider2['token']}"},
    )
    assert wrong_rider.status_code == 403
    assert_error_envelope(wrong_rider.json(), "FORBIDDEN")

    # Customer cannot mark order READY or DELIVERED -> 403
    order_obj = (
        await client.post(
            "/api/orders",
            json={"restaurant_id": actors["restaurants"][0]["id"], "total": 120.0},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    for forbidden_target in ("READY", "DELIVERED"):
        cust_forbidden = await client.post(
            f"/api/orders/{order_obj['id']}/status",
            json={"status": forbidden_target},
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
        assert cust_forbidden.status_code == 403
        assert_error_envelope(cust_forbidden.json(), "FORBIDDEN")

    # Validation error -> 422 unified envelope
    invalid_geo = await client.post(
        f"/api/riders/{rider1['id']}/location",
        json={"lat": 190.0, "lng": 77.59},
        headers={"Authorization": f"Bearer {rider1['token']}"},
    )
    assert invalid_geo.status_code == 422
    assert_error_envelope(invalid_geo.json(), "VALIDATION_ERROR")

    # 404 unified envelope
    missing_order = await client.get(
        "/api/orders/00000000-0000-4000-8000-000000000000",
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert missing_order.status_code == 404
    assert_error_envelope(missing_order.json(), "ORDER_NOT_FOUND")


async def test_eval_actors_disabled_returns_404(make_client):
    client, _app = await make_client({"ENABLE_EVAL_HOOKS": "false"})
    resp = await client.post(
        "/api/eval/actors",
        json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
    )
    assert resp.status_code == 404
    assert_error_envelope(resp.json(), "NOT_FOUND")


async def test_eval_actors_contract_shape(client):
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": 3,
            "restaurants": 2,
            "customers": 2,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 3,
        },
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert len(data["riders"]) == 3
    assert len(data["restaurants"]) == 2
    assert len(data["customers"]) == 2
    for r in data["riders"]:
        assert set(r.keys()) == {"id", "token", "capacity"}
        assert r["capacity"] == 3
    for rest in data["restaurants"]:
        assert set(rest.keys()) == {"id", "token"}
    for cust in data["customers"]:
        assert set(cust.keys()) == {"id", "token"}
