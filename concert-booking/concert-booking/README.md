# Concert Seat Booking Service

A high-concurrency concert ticketing backend designed to survive flash-sale spikes (50,000 seats and 500,000 users arriving in the first 10 minutes) while guaranteeing **zero double-sales**, **automatic hold expiration**, and **"nobody pays for a seat they don't get."**

---

## 1. Design Note: Scaling for 50,000 Seats & 500,000 Users

* **Load Profile & Admission Control (Virtual Waiting Room):** 500,000 users in 10 minutes averages ~830 RPS, with first-30-second bursts reaching 10,000–40,000 RPS. Because at most ~12,500 holds can exist simultaneously (50,000 seats / ~4 seats per order), the vast majority of requests cannot win. A token-bucket virtual waiting room (`POST /shows/{id}/queue`) admits users at a controlled rate (e.g., 4,000/sec, capped at 5,000 active buyers), shielding Redis, Postgres, and the payment gateway from thundering herds.
* **Cheap, Cacheable Seat Map Reads (6.25 KB Bitmap + ETag + SSE):** Representing 50,000 seats as 1 bit per seat shrinks the full venue availability snapshot to **6,250 bytes (~6.25 KB)**. `GET /shows/{id}/seats` caches this bitmap for 1 second with strong/weak `ETag` (`304 Not Modified`) support so CDN/edge caches absorb read storms, while `GET /shows/{id}/seats/stream` pushes real-time Server-Sent Events (SSE) deltas without client polling.
* **Atomic Multi-Seat Holds in Redis via Lua:** The hot path never touches Postgres. Seat IDs are sorted lexicographically to prevent ordering anomalies, and a single-threaded Redis Lua script (`acquire_hold.lua`) checks `EXISTS` across all requested seats before writing `SET ... PX <ttl>` atomically—guaranteeing all-or-nothing holds with native millisecond TTL expiration and zero partial locks. Keys use Redis cluster hash tags (`{show-42}:seat:R001-S001`) so all seats for a show co-locate in one cluster slot.
* **Lock-First, Charge-Second Payment Flow + Outbox Reconciliation:** `POST /holds/{id}/pay` requires an `Idempotency-Key` header and executes an atomic `begin_payment.lua` script first, verifying ownership and transitioning `HELD -> PAYING` while extending the TTL by a payment grace window so a hold cannot expire mid-charge. Only after locking does the service charge the payment gateway, then commits `bookings` and `tickets` in one Postgres transaction enforced by `UNIQUE(show_id, seat_id)`. If the database fails after a successful charge, a `CHARGED` record in `payment_outbox` lets the reconciler worker complete the booking or issue an automatic refund.
* **Fail-Fast Conflict Handling & Horizontal Statelessness:** Contested seat holds fail immediately with `HTTP 409` plus ranked contiguous alternative seats—never blocking threads or queuing inside the hold endpoint. Stateless FastAPI workers scale horizontally behind a load balancer, while Postgres stores durable `holds` and `tickets` so Redis state can be rebuilt cleanly on startup after a failover.
* **Isolated, Optional AI/ML Add-ons Behind Feature Flags:** ML never sits on the transactional lock path. An `IsolationForest` bot detector scores sessions at waiting-room entry to deprioritize scalpers without hard false-positive blocks, while a contiguous seat ranker suggests best available seats on read/conflict paths.

---

## 2. Architecture & Seat State Machine

```text
                    +-----------------------+
                    |  Virtual Waiting Room |
                    |  + Bot Risk Scorer    |
                    +-----------+-----------+
                                |
                                v
+-------------+       +---------+---------+       +-------------------+
|   Client    | ----> |   FastAPI Async   | ----> |  Redis Hot State  |
| (UI/Locust) | <---- |  Stateless Nodes  | <---- |  (Lua + TTL/SSE)  |
+-------------+       +----+---------+----+       +-------------------+
                           |         |
            Charge w/      |         | Durable TX +
          Idempotency Key  v         v UNIQUE(show_id, seat_id)
                  +--------+--+   +--+----------------+
                  |  Payment  |   |    PostgreSQL     |
                  |  Gateway  |   | + Payment Outbox  |
                  +-----------+   +-------------------+
```

### Seat Lifecycle
```text
AVAILABLE --[acquire_hold (Lua)]--> HELD(user, hold_id, expires_at)
    ^                                    |               |
    |---[TTL expires / DELETE hold]------+               |--[begin_payment (Lua + grace TTL)]--> PAYING
    |                                                                                            |
    +---[gateway failure / refund]---------------------------------------------------------------+
                                                                                                 |
                                                                    [DB TX + mark_sold (Lua)]----+--> SOLD
```

---

## 3. Repository Structure

```text
concert-booking/
├── app/
│   ├── main.py                  # FastAPI lifespan, startup crash-recovery rebuild, error handlers
│   ├── api/
│   │   ├── routes.py            # REST + SSE endpoints
│   │   └── schemas.py           # Pydantic request/response contracts
│   ├── core/
│   │   ├── config.py            # Environment & feature-flag settings
│   │   └── logging.py           # Structured JSON logging
│   ├── db/
│   │   ├── models.py            # SQLAlchemy 2 models (Show, Hold, Booking, Ticket, PaymentOutbox)
│   │   └── session.py           # Async engine & session factory
│   ├── domain/
│   │   ├── errors.py            # Typed domain exceptions mapped to HTTP status codes
│   │   ├── models.py            # SeatStatus, HoldStatus, SeatRecord, HoldRecord, SeatEvent
│   │   └── state_machine.py     # Legal state transitions, seat ID formatting & tier pricing
│   ├── store/
│   │   ├── base.py              # SeatStore interface
│   │   ├── memory_store.py      # Zero-infra async in-memory implementation
│   │   ├── redis_store.py       # Production Redis implementation with Lua scripts & PubSub
│   │   └── lua/                 # acquire_hold.lua, begin_payment.lua, mark_sold.lua, release_hold.lua
│   ├── services/
│   │   ├── hold_service.py      # Hold creation, release, conflict alternatives, Postgres rebuild
│   │   ├── payment_service.py   # Idempotent lock-first pay flow & outbox persistence
│   │   ├── payment_gateway.py   # Mock gateway with idempotency & failure/latency injection
│   │   ├── queue_service.py     # Virtual waiting room token bucket
│   │   └── seat_map_cache.py    # 6.25 KB bitmap encoder + ETag + 1s TTL cache
│   ├── workers/
│   │   ├── reaper.py            # Expired hold cleanup + seat-freed event emitter
│   │   ├── reconciler.py        # Outbox recovery (retry DB commit or auto-refund)
│   │   └── runner.py            # Background worker entrypoint
│   └── ml/
│       ├── bot_detector.py      # IsolationForest scalper scorer (waiting room)
│       ├── seat_ranker.py       # Contiguous best-seat scorer (read/conflict path)
│       ├── adaptive_ttl.py      # Abandonment-aware hold TTL advisor
│       └── forecast.py          # Demand RPS forecaster
├── migrations/                  # Alembic async migrations
├── tests/                       # Concurrency, expiry boundary, idempotency, crash-recovery tests
├── loadtest/locustfile.py       # Flash-sale Locust simulation
├── docker-compose.yml           # One-command API + Redis + Postgres + Worker stack
├── Dockerfile
└── requirements.txt
```

---

## 4. How to Run

### Option A: Local Zero-Infrastructure Demo & Test Suite (MemoryStore + SQLite)
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Run all concurrency, expiry, idempotency, and crash-recovery tests
pytest -v

# Start the API server (auto-seeds show-42 with 50,000 seats)
uvicorn app.main:app --reload
```
Open `http://localhost:8000/docs` for interactive Swagger UI.

### Option B: Full Production Stack with Docker Compose (Redis + PostgreSQL + API + Worker)
```bash
docker compose up --build
```
This runs Alembic migrations, starts the FastAPI service on port `8000` backed by Redis Lua scripts and PostgreSQL (`UNIQUE(show_id, seat_id)`), and launches the background reaper/reconciler worker.

### Option C: Run Locust Flash-Sale Load Test
```bash
locust -f loadtest/locustfile.py --host http://localhost:8000
```

---

## 5. Key API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/shows` | Create a concert show (`rows * cols` seats) |
| `POST` | `/shows/{id}/queue` | Enter virtual waiting room (scores bot risk, returns `queue_token`) |
| `GET` | `/shows/{id}/seats` | Fetch 1-bit seat availability bitmap (`ETag` + 1s cache) |
| `GET` | `/shows/{id}/seats/recommendations` | Get top-K contiguous available seats |
| `GET` | `/shows/{id}/seats/stream` | Real-time SSE stream of seat state changes |
| `POST` | `/shows/{id}/holds` | Atomically hold 1..8 seats (`409` returns best alternatives) |
| `POST` | `/holds/{id}/pay` | Lock-first idempotent payment (`Idempotency-Key` header required) |
| `DELETE` | `/holds/{id}` | Release a held order early |
| `GET` | `/bookings/{id}` | Retrieve confirmed booking and ticket details |

---

## 6. Trade-offs & Known Limitations

* **Redis Single-Node Failover Window:** Redis holds ephemeral seat locks for sub-millisecond atomicity. If a primary Redis node fails over before asynchronous replication completes, a few recent unpaid holds could be lost; however, PostgreSQL's `UNIQUE(show_id, seat_id)` constraint and startup rebuild guarantee zero double-sales.
* **Waiting Room Fairness vs. Raw Speed:** Admitting users in bounded batches favors system stability and fairness over raw first-come-first-served bursts, adding slight queue latency during peak spikes.
* **Bitmap Granularity:** The 1-bit seat map encodes `AVAILABLE` vs. `UNAVAILABLE` (held/paying/sold) to keep payloads at ~6.25 KB; exact seat status breakdowns are delivered via SSE deltas and hold responses.
