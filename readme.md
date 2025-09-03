# TinyTasks

Small, production-style Go example showing **Transactional Outbox**, **Idempotent APIs**, **Background Workers (Dispatcher + Consumer)**, **RabbitMQ**, **Reconciliation**, **Telemetry**, **Metrics**, **Swagger**, and **DB migrations**—end-to-end.

> Goal: demonstrate “write to DB once → reliably publish event → idempotently apply side-effects” with minimal moving parts, but real-world practices.

---

## Table of contents

- [What this app does](#what-this-app-does)
- [Why it’s interesting](#why-its-interesting)
- [High-level architecture](#high-level-architecture)
- [Data model](#data-model)
- [Request → Event → Effect flow](#request--event--effect-flow)
- [API](#api)
- [Running locally](#running-locally)
- [Configuration](#configuration)
- [Observability](#observability)
- [Best practices implemented](#best-practices-implemented)
- [Go design & architecture notes](#go-design--architecture-notes)
- [Packages used (and why)](#packages-used-and-why)
- [Troubleshooting](#troubleshooting)
- [Reconciliation design](#reconciliation-design)
- [Roadmap / ideas](#roadmap--ideas)
- [License](#license)

---

## What this app does

A tiny Task API:

- `POST /tasks` creates a task **idempotently** (supports `Idempotency-Key`).
- Within the same DB transaction it appends a row to **`outbox`** (event: `TaskCreated`).
- A **dispatcher** worker polls the outbox (`FOR UPDATE SKIP LOCKED`) and **publishes** to a **RabbitMQ** exchange.
- A **consumer** reads the message and performs the side-effect:
  - writes an audit row (`task_audit`),
  - updates `tasks.status` from `processing` → `done` **idempotently** (guarded by an inbox table).
- A **reconciler** periodically repairs any “stuck” data (orphans, unprocessed outbox, republish, safe finalize).

All of this is instrumented with **OpenTelemetry traces** and **Prometheus metrics**. Swagger UI is available for the API.

---

## Why it’s interesting

It’s the **textbook Outbox** pattern with practical extras:

- **Atomic** write of business data and event append (same transaction).
- **Reliable publish** with **retry/backoff** and **skip-locked** batching.
- **Idempotent consumption** using an `inbox`/processed-events table.
- **Idempotent API** replies cached by `Idempotency-Key`, with optional “refresh on replay”.
- **Self-healing** via a Reconciler (handles corner cases without manual SQL).
- **Easy to run**: Postgres + RabbitMQ via Docker Compose.

---

## High-level architecture

## High-level architecture

```text
+----------+      HTTP       +-------------+     TX (atomic)      +---------+
|  Client  |  POST /tasks →  |  API (Go)   |  INSERT task + outbox| Postgres|
+----------+  Idempotency    +-------------+  commit              +----+----+
       ^                                                        outbox|inbox
       | Response (201)                                             |task_audit
       |                                                            |
       |                       poll batch + SKIP LOCKED             |
       |     +----------------------------+                         |
       |     |    Dispatcher (Go)         |                         |
       |     +----------------------------+                         |
       |           publish JSON payload to RabbitMQ                 |
       |                                                            v
       |                                                 +-------------------+
       |                                                 |   RabbitMQ        |
       |                                                 | (exchange/queue)  |
       |                                                 +-----+-------------+
       |                                                       |
       |                                  consume + idempotent |
       |                                                       v
       |       +-----------------------------+        +---------------------+
       +-------|  Consumer (Go)              |  --->  |  DB side-effect     |
               |  - audit insert             |        |  - update tasks     |
               |  - update tasks: done       |        |  - mark inbox       |
               +-----------------------------+        +---------------------+

```               

---

## Data model

Core tables:

- `tasks(id uuid PK, title, description, status text, created_at, updated_at)`
- `outbox(id bigserial PK, aggregate_type, aggregate_id uuid, type, payload jsonb,
          attempts int, next_attempt_at timestamptz, last_error text, processed_at timestamptz, created_at)`
- `inbox(event_id bigint PK, processed_at timestamptz)`
- `task_audit(id bigserial, task_id uuid, action text, meta jsonb, created_at)`

---

## Request → Event → Effect flow

1. API inserts task (`status='processing'`) + outbox in one TX.  
2. Dispatcher publishes outbox → RabbitMQ, marks processed.  
3. Consumer consumes, writes audit + sets `status='done'`, records inbox.  
4. Reconciler heals orphans/unprocessed/republish/finalize.

---

## API

### Create Task

```http
POST /tasks
Headers:
  Content-Type: application/json
  Idempotency-Key: <optional>

Body:
{
  "title": "Write blog post",
  "description": "Outbox + Idempotency demo"
}
```

201 response with task JSON.

Swagger

http://localhost:8080/swagger/index.html


## Running locally

```
make db-up          # Start Postgres + Adminer + RabbitMQ
make migrate-up     # Apply migrations
make run-api        # Start API (:8080)
make run-worker     # Start Worker (dispatcher+consumer, metrics on :9090/metrics)
```

## Configuration

| Var              | Default                                               | Notes                             |
| ---------------- | ----------------------------------------------------- | --------------------------------- |
| `DATABASE_URL`   | `postgres://app:app@localhost:5432/app?sslmode=disable` | Postgres connection string (pgx) |
| `RABBIT_URL`     | `amqp://app:app@localhost:5672/`                      | RabbitMQ AMQP DSN                 |

---

## Observability

- **Metrics**: exposed at `/metrics` on `:9090`.  
  - Counters: `outbox_processed_total`, `outbox_failed_total`, `consumer_processed_total`, `consumer_skipped_total`  
  - Histograms: dispatcher / consumer batch durations  

- **Tracing**: OpenTelemetry spans around dispatcher batches and consumer message handling.  
  - Default exporter: **stdout** (human-readable).  
  - Easily switchable to OTLP or Jaeger by changing exporter setup.

---

## Best practices implemented

- **Transactional Outbox**: atomic business write + event append.  
- **Skip-locked polling**: efficient, non-blocking, safe for concurrent workers.  
- **Exponential backoff** for retrying failed outbox events.  
- **Idempotent consumption** via `inbox` table.  
- **Idempotent API** with `Idempotency-Key`.  
- **Eventual consistency** explicit: API returns `processing`, worker flips to `done`.  
- **Reconciliation**: background process that heals anomalies (orphans, republish, finalize).  
- **Separation of concerns**: API, Dispatcher, Consumer, Reconciler as distinct loops.  
- **Observability**: Prometheus metrics + OpenTelemetry traces.  
- **Swagger/OpenAPI** docs for API visibility.  
- **Migrations** for reproducible schema setup.  
- **RabbitMQ topology** declared idempotently at worker startup.  

---

## Go design & architecture notes

- **Module:** `tinytasks` (Go 1.25)  
- **Layout:**
- **cmd/**
- **api/**       # HTTP server (chi + swagger)
- **worker/**    # dispatcher + consumer + reconciler
- **internal/**
- **bus/**       # RabbitMQ client (publish/consume)
- **db/**        # pgx pool setup
- **metrics/**   # Prometheus registry/metrics
- **telemetry/** # OpenTelemetry setup
- **tasks/**     # domain service (create/get, idempotency)
- **worker/**    # outbox repo helpers, dispatcher, consumer, reconciler
- **docs/**      # generated swagger
- **migrations/**  # SQL migrations
- **deploy/**      # docker-compose (postgres, adminer, rabbit)
- **pgx & transactions**: explicit begin/commit; `FOR UPDATE SKIP LOCKED` for safe concurrent polling.  
- **Message ID**: RabbitMQ `MessageId` = `outbox.id` → maps to `inbox.event_id`.  
- **Config**: via env vars with sensible defaults.  

---

## Packages used (and why)

- `chi` — lightweight HTTP routing  
- `uuid` — task IDs  
- `pgx` — Postgres driver & pool  
- `amqp091-go` — RabbitMQ client  
- `prometheus/client_golang` — metrics  
- `otel` — OpenTelemetry tracing  
- `swag` & `http-swagger` — OpenAPI docs generation & UI  

---

## Troubleshooting

- **Swagger empty** → run `swag init -g cmd/api/main.go -o internal/docs`  
- **Migrate error** (`file does not exist`) → ensure `./migrations` folder and filenames `NNN_name.up.sql` / `NNN_name.down.sql`.  
- **Rabbit queue Ready=0** → stop consumer (`DISABLE_CONSUMER=1`) to see messages build up.  
- **Stuck tasks** → Reconciler handles automatically (A: synthesize, B: nudge, C: republish, D: finalize).  
- **Postgres UPDATE ... ORDER BY LIMIT error** → fixed using sub-select in Reconciler queries.  

---

## Reconciliation design

- Runs periodically with **advisory lock** (only one active instance).  
- **Batching** with `LIMIT` to avoid big transactions.  
- **Four phases:**
- **A (synthesize)**: outbox for orphan tasks.  
- **B (nudge)**: reset `next_attempt_at`.  
- **C (republish)**: reset `processed_at=NULL`.  
- **D (finalize)**: if proof exists (`inbox` or `task_audit`), mark task `done`.  
- All steps are **idempotent**.  

---

## Roadmap / ideas

- DLQ (dead-letter queue) with RabbitMQ policy  
- Kafka backend (pluggable bus abstraction)  
- More API endpoints (GET/list/delete)  
- Configurable reconciler interval/age/limit via env  
- End-to-end integration tests  

---

## License

MIT


