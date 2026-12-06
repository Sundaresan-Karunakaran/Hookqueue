# hookqueue

A durable, Hookdeck-inspired webhook ingestion and delivery queue built with **FastAPI**, **async SQLAlchemy 2.0 (`psycopg`)**, and **PostgreSQL `FOR UPDATE SKIP LOCKED`**.

`hookqueue` decouples webhook ingestion from downstream HTTP delivery—buffering events durably in PostgreSQL, fanning out deliveries to subscribed destinations, scaling horizontally across worker replicas without double-processing, and providing full delivery attempt observability, exponential backoff retries, and Dead Letter Queue (DLQ) replay.

---

## Features

- **Source → Destination Fan-Out**: One inbound event on a source automatically creates independent `Delivery` jobs for every active destination subscribed to that source.
- **Idempotent Ingestion**: Deduplicates inbound webhooks by `(source_id, external_id)` using `X-Idempotency-Key`, `Idempotency-Key`, or `X-Webhook-Id` headers with PostgreSQL `INSERT ... ON CONFLICT DO NOTHING`.
- **PostgreSQL `SKIP LOCKED` Queue**: Multiple worker replicas safely claim disjoint batches of ready jobs using `FOR UPDATE OF deliveries SKIP LOCKED` backed by partial B-tree indexes.
- **Two-Phase Lease & Crash Recovery**: Workers acquire a short-lived lease (`locked_until`), release the DB connection during outbound HTTP I/O, and a background reaper automatically recovers expired leases if a worker crashes mid-flight.
- **Exponential Backoff & Jitter**: Retries failed deliveries (`5xx`, timeouts, network errors, `4xx`) with equal jitter and respects `Retry-After` headers on `429` / `503` responses.
- **Dead Letter Queue (DLQ) & Replay**: Exhausted deliveries move to `dead_letter` and can be replayed individually or in bulk per destination while preserving monotonic attempt history.
- **Pause / Resume Buffering**: Pausing a destination keeps ingesting and queuing events in `pending` without delivering them until the destination is resumed.
- **Inbound & Outbound HMAC-SHA256 Security**: Verifies inbound signatures (`t=<ts>,v1=<hex>`, `sha256=<hex>`, or raw hex) with replay-window tolerance, and signs outbound webhook requests with `X-Webhook-Timestamp` and `X-Webhook-Signature`.
- **Attempt Audit History**: Records HTTP status code, truncated response body, error message, and latency (ms) for every delivery attempt.
- **Redis-Ready Extension Interfaces**: Includes `QueueNotifier` and `RateLimiter` protocols so Redis Pub/Sub worker wakeups and distributed token-bucket rate limiting can be dropped in without changing core queue logic.

---

## Architecture

```mermaid
flowchart LR
    Producer["Webhook Producer"] -->|"POST /ingest/{source_slug}"| API["FastAPI Ingest API"]
    API -->|"Verify HMAC & deduplicate (source_id, external_id)"| PG[("PostgreSQL 16")]
    API -->|"Fan-out: 1 Delivery per active Destination"| PG
    API -.->|"QueueNotifier (Phase 2: Redis PUBLISH)"| Notifier["Wakeup Hook"]

    subgraph Workers["Worker Replicas (python -m app.worker)"]
        W1["Worker 1"]
        W2["Worker N"]
        Reaper["Stale Lease Reaper"]
    end

    PG <-->|"1. Claim batch: FOR UPDATE OF deliveries SKIP LOCKED"| W1
    PG <-->|"1. Claim batch: FOR UPDATE OF deliveries SKIP LOCKED"| W2
    W1 -->|"2. Async HTTP POST + Outbound HMAC"| Target1["Destination A"]
    W2 -->|"2. Async HTTP POST + Outbound HMAC"| Target2["Destination B"]
    W1 -->|"3. Ack / Backoff Retry / DLQ + DeliveryAttempt"| PG
    Reaper -->|"Recover expired processing leases"| PG
```

### Delivery Lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: Event ingested & fanned out
    pending --> processing: Worker claims via SKIP LOCKED (sets locked_until)
    processing --> succeeded: HTTP 2xx response
    processing --> pending: Non-2xx / network error (attempt_count < max_attempts)
    processing --> pending: Stale lease expired (reaper recovery)
    processing --> dead_letter: Attempts exhausted (attempt_count >= max_attempts)
    dead_letter --> pending: Manual replay API (resets attempt_count = 0)
```

### Core Design Choices

1. **Two-Phase Claim & Ack (No Long Transactions)**: Workers never hold a PostgreSQL transaction or row lock open while waiting on slow downstream HTTP endpoints. A worker claims a batch in milliseconds (`status = 'processing'`, `locked_until = now() + lease`), commits, performs async HTTP delivery via a shared `httpx.AsyncClient`, and completes the attempt in a second short transaction guarded by `(id, status = 'processing', locked_by = worker_id)`.
2. **Table-Scoped Row Locking**: The claim query uses `FOR UPDATE OF deliveries SKIP LOCKED` so PostgreSQL only locks `deliveries` rows and never contends on shared `destinations` rows across concurrent workers.
3. **Partial Queue Indexes**:
   - `ix_deliveries_pending_ready` on `(next_attempt_at, id) WHERE status = 'pending'` keeps queue scans fast regardless of historical `succeeded` volume.
   - `ix_deliveries_processing_lease` on `(locked_until) WHERE status = 'processing'` keeps stale-lease reaping fast.

### Data Model

| Entity | Role |
| --- | --- |
| **Source** | Inbound webhook provider (`slug`, optional `signing_secret`, `signature_header`, `is_active`). |
| **Destination** | Downstream HTTP target subscribed to a source (`url`, optional outbound `signing_secret`, `custom_headers`, `max_attempts`, `timeout_seconds`, `rate_limit_per_second`, `is_active`, `is_paused`). |
| **Event** | Immutable inbound payload and sanitized headers with unique `(source_id, external_id)` deduplication. |
| **Delivery** | Queued job row per `(event, destination)` pair claimed by workers via `SKIP LOCKED`. |
| **DeliveryAttempt** | Append-only audit log of every HTTP attempt (`attempt_number`, `status`, `response_status_code`, `response_body`, `error_message`, `latency_ms`). |

---

## Tech Stack

- **Python** 3.13+ (`uv` for dependency management)
- **FastAPI** + **Pydantic v2**
- **SQLAlchemy 2.0 (Async)** + **`psycopg` v3**
- **Alembic** for schema migrations
- **PostgreSQL 16**
- **httpx** for async outbound webhook delivery
- **pytest** + **pytest-asyncio** for integration tests

---

## Quickstart

### 1. Configure Environment

Create a `.env` file in the project root:

```dotenv
POSTGRES_USER=jobQueue
POSTGRES_PASSWORD=jobQueue
POSTGRES_DB=jobQueue

DATABASE_URL=postgresql+psycopg://jobQueue:jobQueue@localhost:5432/jobQueue
```

### 2. Install Dependencies & Start PostgreSQL

```bash
uv sync
docker compose up -d db --wait
uv run alembic upgrade head
```

### 3. Run the API Server & Workers

Start the FastAPI server (Swagger UI at `http://localhost:8000/docs`):

```bash
uv run uvicorn app.main:app --reload
```

Start one or more worker replicas in separate terminals:

```bash
uv run python -m app.worker
```

---

## Usage Walkthrough

1. **Create a Source**:

   ```bash
   curl -X POST http://localhost:8000/api/sources \
     -H "Content-Type: application/json" \
     -d '{"name": "Stripe", "slug": "stripe"}'
   ```

2. **Create a Destination**:

   ```bash
   curl -X POST http://localhost:8000/api/destinations \
     -H "Content-Type: application/json" \
     -d '{
       "source_id": 1,
       "name": "Billing Service",
       "url": "http://127.0.0.1:9000/webhook",
       "signing_secret": "outbound_secret",
       "max_attempts": 5
     }'
   ```

3. **Ingest a Webhook**:

   ```bash
   curl -X POST http://localhost:8000/ingest/stripe \
     -H "Content-Type: application/json" \
     -H "X-Idempotency-Key: evt_001" \
     -H "X-Event-Type: invoice.paid" \
     -d '{"invoice_id": "in_123", "amount": 4900}'
   ```

   Sending the same `X-Idempotency-Key` again returns `{"event_id": 1, "deduplicated": true, "deliveries_created": 0}`.

4. **Inspect Deliveries & Attempt Logs**:

   ```bash
   curl http://localhost:8000/api/deliveries
   curl http://localhost:8000/api/deliveries/1
   ```

5. **Replay Dead-Letter Deliveries**:

   ```bash
   # Single delivery
   curl -X POST http://localhost:8000/api/deliveries/1/replay

   # All dead-letter deliveries for a destination
   curl -X POST http://localhost:8000/api/destinations/1/replay-dlq
   ```

6. **Pause / Resume a Destination**:

   ```bash
   curl -X POST http://localhost:8000/api/destinations/1/pause
   curl -X POST http://localhost:8000/api/destinations/1/resume
   ```

---

## API Endpoints

| Method & Path | Description |
| --- | --- |
| `GET /health` | Database connectivity check (`SELECT 1`). |
| `POST /ingest/{source_slug}` | Ingest a webhook, verify optional HMAC signature, deduplicate, and fan out deliveries. |
| `POST /api/sources` | Create a webhook source. |
| `GET /api/sources` | List sources. |
| `GET /api/sources/{source_id}` | Get a source by ID. |
| `PATCH /api/sources/{source_id}` | Update a source. |
| `DELETE /api/sources/{source_id}` | Delete a source and its cascaded records. |
| `POST /api/destinations` | Create a destination subscribed to a source. |
| `GET /api/destinations` | List destinations (filterable by `source_id`). |
| `GET /api/destinations/{destination_id}` | Get a destination by ID. |
| `PATCH /api/destinations/{destination_id}` | Update destination settings, headers, or secret. |
| `DELETE /api/destinations/{destination_id}` | Delete a destination. |
| `POST /api/destinations/{destination_id}/pause` | Pause delivery while continuing to buffer events. |
| `POST /api/destinations/{destination_id}/resume` | Resume a paused destination. |
| `POST /api/destinations/{destination_id}/replay-dlq` | Bulk replay all `dead_letter` deliveries for a destination. |
| `GET /api/events` | List ingested events (filterable by `source_id`, `event_type`). |
| `GET /api/events/{event_id}` | Get an event and its fanned-out deliveries. |
| `GET /api/deliveries` | List deliveries (filterable by `status`, `destination_id`, `event_id`). |
| `GET /api/deliveries/{delivery_id}` | Get delivery state and full `attempts` audit history. |
| `POST /api/deliveries/{delivery_id}/replay` | Re-enqueue a single delivery. |

---

## Configuration

All settings can be configured via environment variables or `.env`:

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | *(required)* | PostgreSQL connection string (`postgresql+psycopg://...`). |
| `WORKER_ID_PREFIX` | `worker` | Prefix used to build unique worker lease identifiers. |
| `WORKER_BATCH_SIZE` | `25` | Maximum deliveries claimed per `SKIP LOCKED` query. |
| `WORKER_CONCURRENCY` | `20` | Maximum concurrent outbound HTTP requests per worker. |
| `WORKER_POLL_INTERVAL_SECONDS` | `0.5` | Idle sleep interval when no work is queued. |
| `WORKER_LEASE_SECONDS` | `120` | Processing lease duration before a job is considered stale. |
| `REAPER_INTERVAL_SECONDS` | `15.0` | How often the worker checks for expired processing leases. |
| `DEFAULT_MAX_ATTEMPTS` | `5` | Default retry budget for deliveries. |
| `DEFAULT_TIMEOUT_SECONDS` | `10` | Default outbound HTTP request timeout. |
| `RETRY_BASE_DELAY_SECONDS` | `5.0` | Base delay for exponential backoff (`base * 2^(attempt - 1)`). |
| `RETRY_MAX_DELAY_SECONDS` | `3600.0` | Maximum backoff delay cap in seconds. |
| `MAX_RESPONSE_BODY_CHARS` | `4096` | Maximum response body length persisted per attempt. |
| `INBOUND_SIGNATURE_TOLERANCE_SECONDS` | `300` | Allowed clock drift for timestamped inbound HMAC signatures. |

---

## Running Tests

Ensure PostgreSQL is running and migrations are applied, then run:

```bash
uv run pytest -v
```

---

## Roadmap

- **Redis Pub/Sub Wakeups**: Implement `QueueNotifier` via Redis `PUBLISH`/`SUBSCRIBE` to wake idle workers immediately upon ingestion instead of polling.
- **Distributed Rate Limiting**: Implement `RateLimiter` via a Redis token bucket keyed by `destination.rate_limit_per_second` across worker replicas.
- **Worker Heartbeat**: Extend processing leases dynamically for long-running destination requests.
- **Routing Filters & Transformations**: Add per-destination payload/event-type filtering rules.
