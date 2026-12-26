# Tomato Live — System Architecture

## High-Level System Diagram

```mermaid
flowchart LR
    Clients["Customers / Restaurants / Riders / Ops"] -->|"HTTPS + JWT / SSE"| RL["Redis Sliding-Window Rate Limiter"]
    Webhook["Payment Provider"] -->|"POST /api/payments/webhook (HMAC-SHA256)"| API["FastAPI Async Gateway"]
    RL --> API

    API -->|"Orders, Idempotency, State Machine, Offer Accept (FOR UPDATE)"| PG[("PostgreSQL 16")]
    API -->|"5s GPS Pings (GEOADD, ZADD, HSET)"| Redis[("Redis 7")]
    API -->|"RPUSH dispatch:queue (on READY)"| Redis
    API -->|"Tool Calls + gemini-2.5-flash"| Gemini["Google GenAI SDK + Grounded Fallback"]

    Redis -->|"BLPOP dispatch:queue"| Dispatcher["Async Dispatch Worker"]
    Dispatcher -->|"GEOSEARCH + Surge + Batching"| Redis
    Dispatcher -->|"INSERT PENDING Offer (Partial Unique Index)"| PG

    TimeoutReaper["Offer Timeout Reaper (1s)"] -->|"Expire >30s & Re-enqueue"| PG
    TimeoutReaper --> Redis

    OfflineReaper["Offline Rider Reaper (5s)"] -->|"Sweep silent >60s from riders:geo"| Redis

    Redis -->|"Pub/Sub order:track:{order_id}"| SSE["SSE Live Tracking Stream"]
    SSE --> Clients
```

---

## PostgreSQL Data Model (`app/db/migrations/001_init.sql`)

| Table | Purpose | Key Columns & Constraints |
| --- | --- | --- |
| `users` | Unified identity table across all 4 roles | `id UUID PK`, `email UNIQUE`, `role CHECK ('customer','restaurant','rider','admin')`, `password_hash` |
| `restaurants` | Restaurant coordinates | `id UUID PK FK -> users(id)`, `lat`, `lng` with WGS84 `CHECK` bounds |
| `riders` | Rider fleet capacity & live load | `id UUID PK FK -> users(id)`, `capacity`, `active_order_count`, `CHECK (active_order_count >= 0 AND active_order_count <= capacity)` |
| `orders` | Core order lifecycle & assignment | `id UUID PK`, `customer_id`, `restaurant_id`, `assigned_rider_id`, `status`, `payment_status`, `items JSONB`, `total`, `delivery_lat/lng`, `eta_seconds`, `is_batched`, `batch_id`, `surge_multiplier`, lifecycle timestamps |
| `idempotency_keys` | Request deduplication for `POST /api/orders` | `PRIMARY KEY (idempotency_key, customer_id)`, `request_hash`, `status_code`, `response_json` |
| `webhook_events` | Payment webhook replay protection | `event_id TEXT PRIMARY KEY`, `event_type`, `order_id`, `payload JSONB` |
| `dispatch_offers` | Rider assignment offers & 30s TTLs | `id UUID PK`, `order_id`, `rider_id`, `status`, `is_batch_offer`, `surge_multiplier`, `expires_at`, **partial unique index** `uq_one_pending_offer_per_order ON (order_id) WHERE status = 'PENDING'` |
| `ops_delay_events` | AI support delay classifications | `id UUID PK`, `order_id`, `delay_reason`, `diagnostics_json`, `model_used`, `created_at` |

---

## Redis Data Structures & Key Map

| Key | Redis Type | Purpose |
| --- | --- | --- |
| `riders:geo` | `GEO` (Sorted Set) | Active online rider `(lng, lat)` spatial index queried via `GEOSEARCH ... BYRADIUS ... ASC` |
| `riders:last_seen` | `ZSET` | Unix epoch of each rider's latest heartbeat; scores older than `now - 60s` are filtered at query time and swept every `5s` |
| `rider:loc:{rider_id}` | `HASH` | Latest `lat`, `lng`, `updated_at`, `speed_kmh`, `heading` for live tracking & AI diagnostics |
| `riders:known` | `SET` | Fast existence cache avoiding DB lookups on 5-second rider GPS pings |
| `rider:offer_gen:{id}` / `clean_gen:{id}` | `STRING` (TTL 2m/1h) | Race-free Redis Lua CAS empty-poll cache cutting >95% of `GET /offers` Postgres queries |
| `rider:active_orders:{rider_id}` | `SET` | Active `order_id`s assigned to this rider so GPS pings compute ETAs without querying PostgreSQL |
| `order:route:{order_id}` | `HASH` (TTL 24h) | Cached `status`, `rest_lat/lng`, `deliv_lat/lng`, `eta_seconds` for zero-DB hot-path ETA updates |
| `order:track:{order_id}` | `Pub/Sub Channel` | Real-time JSON stream (`ORDER_STATUS_CHANGED`, `RIDER_ASSIGNED`, `RIDER_LOCATION`, `PAYMENT_UPDATED`) pushed to SSE clients |
| `dispatch:queue` | `LIST` | FIFO queue fed when orders transition to `READY` or timeout-failover; consumed via `BLPOP` |
| `dispatch:offer_timeouts` | `ZSET` | Maps `offer_id -> expires_at_unix` for O(log N) 1-second timeout reaper scans |
| `dispatch:retry_queue` | `ZSET` | Non-blocking delayed retry queue (`now + 1.5s`) when all nearby riders are momentarily full |
| `surge:zones` | `HASH` | Live ~2.2 km grid cell demand/supply ratios & surge multipliers (`1.0x–2.5x`) |
| `rl:{scope}:{actor_id}` | `ZSET` | Millisecond sliding-window timestamps manipulated atomically via Lua script |

---

## Concurrency & Walkthrough Deep-Dives

### 1. Preventing Double Assignment & Over-Capacity
Double assignment and capacity overflows are prevented at **three independent layers**:
1. **Offer Creation Guard (`uq_one_pending_offer_per_order`)**: PostgreSQL enforces a partial unique index `UNIQUE (order_id) WHERE status = 'PENDING'`. Even if duplicate queue messages or retries fire simultaneously, at most one `PENDING` offer can exist per order.
2. **Deterministic Row Locking (`orders -> riders -> dispatch_offers`)**: `accept_dispatch_offer` and `transition_order_status` (`DELIVERED`) always acquire `SELECT ... FOR UPDATE` locks in the exact global order `orders -> riders -> dispatch_offers`, eliminating deadlocks. Inside the locked transaction:
   - `order.status == 'READY'` and `order.assigned_rider_id IS NULL` are verified atomically.
   - `rider.active_order_count < rider.capacity` is verified atomically.
   - `orders.assigned_rider_id` is set on the single scalar column and `riders.active_order_count` is incremented.
3. **Database `CHECK` Constraint Safety Net**: `riders` enforces `CHECK (active_order_count >= 0 AND active_order_count <= capacity)` at the storage engine level.

### 2. Accepting After the 30-Second Offer Timeout
When a rider calls `POST /api/riders/{id}/offers/{offerId}/accept` after the 30-second deadline (even in the sub-second window before the 1-second reaper runs):
1. Inside the locked transaction, PostgreSQL evaluates `(expires_at <= NOW()) AS is_expired` using the authoritative database clock.
2. If `offer.status == 'EXPIRED'` or `is_expired` is true:
   - If still `PENDING`, the transaction updates `dispatch_offers.status = 'EXPIRED'` and **commits** that transition first (using a post-commit flag rather than raising inside the transaction block so the state update is not rolled back).
   - Post-commit, if the order is still `READY` and unassigned, `order_id` is pushed back onto `dispatch:queue` so the dispatch worker immediately skips previously expired `tried_riders` and offers the order to the next nearest online rider.
   - The late caller receives `409 Conflict` (`OFFER_EXPIRED`).

### 3. Scaling High-Frequency 5-Second Rider Location Writes
At 100+ active riders (or 5,000+ in production) pinging every 5 seconds, writing GPS rows to PostgreSQL would generate heavy WAL/vacuum/index churn on `orders` and `riders`. Instead:
1. `POST /api/riders/{id}/location` performs **zero PostgreSQL writes**. A single Redis pipeline executes `GEOADD riders:geo`, `ZADD riders:last_seen`, `HSET rider:loc:{id}`, and `SMEMBERS rider:active_orders:{id}`.
2. Active order coordinates live in Redis (`order:route:{order_id}`), so ETA recalculation and Redis Pub/Sub fan-out execute purely in memory in < 2 ms.
3. Riders silent for `> 60s` are excluded immediately at query time via `riders:last_seen` score checks and purged from `riders:geo` every 5 seconds by `offline_rider_reaper_loop`.

---

## Engineering Trade-offs

| Decision | Chosen Approach | Alternative | Why Chosen |
| --- | --- | --- | --- |
| **Realtime Tracking** | **Server-Sent Events (SSE)** | WebSockets | Order tracking is server-to-client unidirectional; SSE works natively over standard HTTP/TLS, supports simple JWT `?token=` auth for `EventSource`, requires no sticky connection upgrade state, and includes 15s keep-alive comments for cloud proxies. |
| **Spatial Index** | **Redis GEO** | PostGIS | Redis GEO keeps high-frequency 5s rider GPS updates strictly in memory (`O(log N)` geohash skiplist) without PostgreSQL disk/WAL amplification, while `GEOSEARCH ... BYRADIUS ... ASC` serves nearest-rider lookups in sub-millisecond latency. |
| **Concurrency Control** | **PostgreSQL Row Locks (`SELECT ... FOR UPDATE`) + Partial Unique Index** | Redis Distributed Locks (Redlock) | Order assignment (`orders.assigned_rider_id`) and rider capacity (`riders.active_order_count`) are durable relational invariants. Locking inside the ACID transaction alongside the state update removes split-brain lock-expiry races between Redis and PostgreSQL. |
| **Idempotent Order Creation** | **`INSERT ... ON CONFLICT DO NOTHING` + `SELECT ... FOR UPDATE`** | Application-level cache check | Under 20 concurrent identical `Idempotency-Key` requests, PostgreSQL blocks concurrent duplicate inserters on the unique index until the winning transaction commits, returning the exact original response with zero duplicate rows. |
