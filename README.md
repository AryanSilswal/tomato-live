# Tomato Live — Order Dispatch & Live Tracking Backend

Production-ready asynchronous backend for **AccioJob India AI Open Round 2 (Software Engineer — Backend, Build Track)**.

Tomato Live handles high-throughput food order placement, HMAC-signed payment webhooks, strict transactional order state machines, high-frequency 5-second rider GPS ingestion in Redis GEO, concurrency-safe asynchronous rider dispatch with 30-second offer expiry failover, live SSE order tracking with dynamic road-factor ETAs, and tool-grounded Gemini 2.5 Flash customer support.

---

## Feature Status Checklist

| Requirement | Area | Status | Notes |
| --- | --- | --- | --- |
| **M1** | Auth, RBAC, Validation & Error Envelope | Implemented | JWT Bearer auth (`customer`, `restaurant`, `rider`, `admin`), Pydantic v2, unified `{"error": {"code", "message", "details"}}`, Swagger UI at `/docs` |
| **M2** | Order State Machine & Idempotency | Implemented | `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + cancellation rules, `SELECT ... FOR UPDATE`, PostgreSQL `idempotency_keys` (`20`-way concurrent safe) |
| **M3** | Rider Locations & Offline Detection | Implemented | Redis-only `GEOADD`/`ZADD`/`HSET` hot path, query-time + 5s background reaper removing riders silent `> 60s` |
| **M4** | Async Dispatch & 30s Timeout Failover | Implemented | Redis queue (`dispatch:queue`), background worker, partial unique pending-offer index, deterministic `orders -> riders -> dispatch_offers` lock order, `409 OFFER_EXPIRED` post-timeout |
| **M5** | Real-Time SSE Tracking & ETA | Implemented | `GET /api/orders/:id/track` (`text/event-stream`), initial snapshot, Redis Pub/Sub live updates, Haversine × 1.3 road-factor ETA, 15s keep-alive |
| **M6** | Signed Payment Webhook | Implemented | Raw-byte HMAC-SHA256 `X-Signature: t=...,v1=...`, 300s timestamp replay window, `webhook_events` deduplication, `PAYMENT_REQUIRED` precondition |
| **M7** | Tool-Grounded AI Support & Delay Triage | Implemented | `POST /api/support/ask` with `gemini-2.5-flash` + 3 live DB/Redis tool functions + deterministic grounded fallback; delay logs at `GET /api/ops/delays` |
| **G1** | Dispatch Concurrency Integration Tests | Implemented | 21 integration tests in `tests/` covering multi-rider races, `capacity=2` under 5 concurrent accepts, post-timeout `409`, 20-way idempotency, multiplexed SSE, AI tools, stale surge TTL pruning |
| **G2** | City Load Simulator | Implemented | `scripts/simulator.py` simulating 100 moving riders & 300 concurrent orders with zero double-assignment & zero capacity-violation verification |
| **Bonus 1** | Route Batching | Implemented | Co-assigns up to 2 route-aligned orders (`<= 1.5 km` to restaurant, `<= 2.5 km` drop-off detour) with shared `batch_id` & `is_batched=true` |
| **Bonus 2** | Surge-Aware Assignment | Implemented | Real-time ~2.2 km geo-grid demand/supply surge multiplier (`1.0x–2.5x`), wider search radius under surge, exposed at `GET /api/metrics/surge` |
| **Bonus 3** | Smart Sliding-Window Rate Limiting | Implemented | Redis Lua sliding-window limiter keyed by authenticated actor ID, `429` + `X-RateLimit-*` + `Retry-After` headers, `/health` & `/api/eval/*` exempt |

---

## Architecture Overview

- **API & Realtime Gateway (`app/api/`, `app/main.py`)**: Async FastAPI + Uvicorn serving REST endpoints, OpenAPI Swagger docs (`/docs`), health check (`/health`), and SSE tracking (`/api/orders/{id}/track`).
- **Domain Services (`app/services/`)**: Pure async business logic separated by domain (`auth_service`, `eval_service`, `order_service`, `payment_service`, `rider_service`, `dispatch_service`, `support_service`).
- **Background Workers (`app/workers/dispatch_worker.py`)**: Three managed asyncio tasks inside FastAPI lifespan:
  1. `dispatch_consumer_loop`: Consumes `READY` orders from `dispatch:queue` (never inside the HTTP request).
  2. `offer_timeout_reaper_loop`: Expires `PENDING` offers after 30s (`1s` tick) and re-enqueues unassigned orders + retry-queue backoffs.
  3. `offline_rider_reaper_loop`: Sweeps riders silent for `> 60s` out of `riders:geo` (`5s` tick).
- **Persistence (`app/db/`)**: PostgreSQL (`asyncpg` pool + advisory-locked startup migrations) and Redis (`redis.asyncio` over standard TCP).

See [ARCHITECTURE.md](ARCHITECTURE.md) for the Mermaid system diagram, database schema, Redis key map, concurrency walkthrough, and design trade-offs.

---

## Quick Start (Local Development)

### Prerequisites
- Python **3.12**
- PostgreSQL **16+**
- Redis **7+**

### 1. Configure Environment
```bash
cp .env.example .env
```
Edit `.env` with your PostgreSQL/Redis connection strings and secrets.

> **Evaluation Deployment Settings (IMPORTANT):**
> When deploying for automated evaluation, ensure these two environment variables are set on your host:
> - `ENABLE_EVAL_HOOKS=true` (enables `POST /api/eval/actors`)
> - `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` (matches the evaluator's webhook signing secret; never hardcoded in source code)

### 2. Install & Run
```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```
Migrations and demo accounts apply automatically on startup. Open `http://localhost:8000/docs` for Swagger UI.

---

## Docker Compose Setup

```bash
# Set required secrets in your shell or .env before starting
export PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test
export JWT_SECRET=$(python -c "import secrets; print(secrets.token_urlsafe(32))")

docker compose up --build
```
The API will be live at `http://localhost:8000`, Swagger UI at `http://localhost:8000/docs`, and health check at `http://localhost:8000/health`.

---

## Cloud Deployment (Render + Neon PostgreSQL + Redis Cloud)

Production is deployed as an async Docker container on **Render**, backed by **Neon PostgreSQL**, **Redis Cloud**, and **Google AI Studio (`gemini-2.5-flash`)**:

- **Live Base URL:** `https://tomato-live-ocyy.onrender.com`
- **Swagger UI:** `https://tomato-live-ocyy.onrender.com/docs`
- **Health Check:** `https://tomato-live-ocyy.onrender.com/health`

### Deploying on Render
1. Push this repository to a **public** GitHub repo.
2. Create a PostgreSQL database (e.g., **Neon**) and a Redis instance (e.g., **Redis Cloud**), or use the included `render.yaml` Blueprint.
3. On Render, create a **Docker Web Service** pointing to the repository (`main` branch), and set these **Environment Variables**:
   - `DATABASE_URL=<your-neon-postgres-connection-string>`
   - `REDIS_URL=<your-redis-cloud-connection-string>`
   - `JWT_SECRET=<strong-32-plus-char-random-secret>`
   - `ENABLE_EVAL_HOOKS=true`
   - `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
   - `GEMINI_API_KEY=<your-google-ai-studio-api-key>` (optional; deterministic tool-grounded fallback engages automatically if unset or rate-limited)
4. Verify `/health` returns `200 {"status": "ok", "postgres": "up", "redis": "up"}` in an incognito browser window.

The container automatically binds to `0.0.0.0:$PORT` using the `PORT` environment variable injected by Render.

---

## `.env.example` Reference

| Variable | Description | Evaluation / Production Guidance |
| --- | --- | --- |
| `PORT` | HTTP server port | Default `8000` (overridden automatically by Render) |
| `DATABASE_URL` | PostgreSQL DSN for `asyncpg` | `postgresql://user:pass@host:5432/db` |
| `REDIS_URL` | Standard TCP Redis URL | `redis://host:6379/0` or `rediss://...` |
| `JWT_SECRET` | HS256 signing secret | Set a strong 32+ byte random secret in production |
| `JWT_EXPIRE_MINUTES` | JWT lifetime in minutes | Default `1440` (24 hours) |
| `ENABLE_EVAL_HOOKS` | Enables `POST /api/eval/actors` (`404` when false) | Set `true` on evaluation deployment |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 secret for `POST /api/payments/webhook` | Set to `whsec_aiopen_r2_test` on evaluation deployment |
| `OFFER_TTL_SECONDS` | Rider dispatch offer expiry window | Default `30` seconds |
| `RIDER_OFFLINE_SECONDS` | Silence threshold before rider goes offline | Default `60` seconds |
| `GEMINI_API_KEY` | Google AI Studio key for `gemini-2.5-flash` | Optional; deterministic tool-grounded fallback engages if blank/rate-limited |
| `GEMINI_MODEL` | Gemini model ID | Default `gemini-2.5-flash` |
| `RATE_LIMIT_ENABLED` | Enable Redis sliding-window rate limiter | Default `true` |
| `RATE_LIMIT_*_PER_MIN` | Per-actor requests/min limits | Tuned generously (`600` customer/rider, `1200` restaurant, `2000` admin, `20` support, `60` auth) |

---

## Seeded Demo Accounts (Incognito Testing)

Seeded automatically on startup for testing all 4 RBAC roles at `POST /api/auth/login`:

| Role | Email | Password | Notes |
| --- | --- | --- | --- |
| `customer` | `customer@tomato.live` | `tomato-demo-password` | Can place orders, cancel `PLACED` orders, track, ask AI support |
| `restaurant` | `restaurant@tomato.live` | `tomato-demo-password` | Pre-seeded at `(12.9716, 77.5946)`; can accept & mark `READY` |
| `rider` | `rider@tomato.live` | `tomato-demo-password` | Capacity `2`; ping `/api/riders/{id}/location` to go online |
| `admin` | `admin@tomato.live` | `tomato-admin-password` | Full access including `GET /api/ops/delays` |

---

## API & SSE Usage Examples

### Sign and Trigger Payment Webhook (Python)
```python
import hashlib, hmac, json, os, time, httpx

body = json.dumps({
    "id": "evt_demo_001",
    "type": "payment.succeeded",
    "data": {"order_id": "<ORDER_UUID>", "amount": 250.0},
}).encode("utf-8")

t = int(time.time())
secret = os.environ["PAYMENT_WEBHOOK_SECRET"]
sig = hmac.new(secret.encode(), f"{t}.".encode() + body, hashlib.sha256).hexdigest()

httpx.post(
    "http://localhost:8000/api/payments/webhook",
    content=body,
    headers={"Content-Type": "application/json", "X-Signature": f"t={t},v1={sig}"},
)
```

### Live SSE Tracking (`curl`)
```bash
curl -N "http://localhost:8000/api/orders/<ORDER_UUID>/track?token=<CUSTOMER_JWT>"
```
Emits an immediate `event: snapshot` followed by real-time `event: update` messages (`ORDER_STATUS_CHANGED`, `RIDER_ASSIGNED`, `RIDER_LOCATION` with live `eta_seconds` / `eta_minutes`) and `: keepalive` comments every 15 seconds.

---

## Running Automated Tests & City Simulator

### Integration Test Suite (`pytest`)
```bash
pytest -v
```
Tests run against live PostgreSQL (`TEST_DATABASE_URL` or `tomato_live_test`) and Redis (`TEST_REDIS_URL` or Redis DB `1`), isolating state before every test.

### City Load Simulator (`scripts/simulator.py`)
```bash
# Start API server first, then run 100 moving riders + 300 concurrent orders:
PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test python scripts/simulator.py --base-url http://127.0.0.1:8000 --orders 300 --riders 100
```
The simulator verifies `0` double assignments, `0` rider capacity violations, and `100%` delivery completion across all simulated orders.

---

## AI Usage Log

- **Tools Used**: Coding assistant used during architecture scaffolding, SQL schema drafting, integration test generation, and load simulator scripting.
- **Key Engineering Decisions Reviewed & Verified**:
  - Enforced deterministic global lock ordering (`orders -> riders -> dispatch_offers`) across all PostgreSQL `SELECT ... FOR UPDATE` transactions to prevent deadlocks under concurrent acceptance + delivery updates.
  - Caught and prevented transaction rollback traps on post-timeout acceptance (`409 OFFER_EXPIRED`) by committing the `EXPIRED` status update before re-enqueueing and raising the `409` response.
  - Moved rider GPS hot writes (`POST /api/riders/:id/location`) entirely to Redis (`GEOADD` + `ZADD` + `HSET` + `PUBLISH`) with cached `order:route:<order_id>` metadata so 5-second fleet pings avoid PostgreSQL contention.
  - Validated raw request bytes before JSON parsing in `POST /api/payments/webhook` and isolated `PAYMENT_WEBHOOK_SECRET` strictly to runtime environment variables.
  - Audited every line of all modules, tests, and simulator outputs directly against live PostgreSQL 16 and Redis 7 execution.
