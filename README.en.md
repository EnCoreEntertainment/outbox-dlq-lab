# outbox-dlq-lab

[Русская версия](README.md)

A small yet realistic reference implementation of asynchronous service-to-service
messaging **without dual-write**: a transactional outbox in PostgreSQL 16, a
relay using `FOR UPDATE SKIP LOCKED` and publisher confirms, an idempotent
consumer, TTL retry queues with `x-death`, a DLQ with redrive, HMAC-signed HTTP
delivery and Prometheus metrics. Go 1.23, RabbitMQ 3.13, Docker Compose.

> Every password, key and secret in this repository is a demo value
> (`outbox`, `demo`, `demo-webhook-secret`). Do not use them in production.

## Features

- Order creation (`orders`) and the `order.created` event (`outbox`) are
  committed in a single PostgreSQL transaction.
- Relay: selects a candidate batch → opens a short per-row transaction with
  `FOR UPDATE SKIP LOCKED` → publishes `persistent` + `mandatory` with publisher
  confirms → sets `published_at`. Concurrent relays never publish the same row.
- Publish failures: `attempts += 1`, `last_error`, exponential backoff
  `base·2^(attempts−1)` with `+0..20%` jitter; after 5 attempts `dead = true`.
- RabbitMQ outage is treated as an infrastructure failure: the relay reconnects
  without burning `attempts` and without marking events dead.
- Idempotent consumer: `processed_events (event_id, consumer)` +
  `UPDATE orders SET status='confirmed'` + HMAC-SHA256 HTTP call to
  `mock-target` in one transaction; a redelivered event is acked with no effect.
- Retry via TTL queues `5s → 15s → 30s`, attempt counter taken from `x-death`;
  after 5 failures the message goes to `events.dlq` and the outbox row is
  marked `dead = true`.
- API redrive resets `dead/attempts/last_error/published_at`, and the relay
  publishes the event again.
- API protected by `X-Api-Key`; `/healthz`, `/readyz`, `/metrics`; embedded
  migrations; graceful shutdown on SIGTERM/SIGINT; demo failure injection.

## Architecture

```mermaid
flowchart LR
  API[cmd/api: orders] -->|"BEGIN; INSERT orders; INSERT outbox; COMMIT"| PG[(PostgreSQL 16)]
  RELAY[cmd/relay] -->|"SELECT ... FOR UPDATE SKIP LOCKED"| PG
  RELAY -->|"publish mandatory + confirms"| MQ[(RabbitMQ: events)]
  MQ -->|"consume, prefetch"| CONS[cmd/consumer]
  CONS -->|"idempotent: processed_events + orders + webhook"| PG
  CONS -->|"nack -> events.retry (TTL 5s/15s/30s)"| MQ
  CONS -->|"after 5 failures"| DLQ[(RabbitMQ: events.dlq)]
  CONS -->|"HMAC-SHA256 POST /events"| T[cmd/mock-target]
  ADMIN[cmd/api: /v1/dlq, redrive] -->|"reset dead/attempts in outbox"| PG
  RELAY -.->|"redrive: republish"| MQ
```

- `cmd/api` — REST API for orders, outbox/DLQ, redrive, health/ready/metrics.
- `cmd/relay` — publishes outbox rows to RabbitMQ, backoff and dead marking.
- `cmd/consumer` — event processing, retry/DLQ, admin failure injection, metrics.
- `cmd/mock-target` — HTTP receiver with HMAC verification and delivery counters.
- `cmd/migrate` — embedded SQL migrations guarded by an advisory lock.
- `internal/*` — domain, SQL/transactions, broker, relay, consumer, API,
  mock-target, metrics, config, integration tests.

Data model: `orders`, `outbox`, `processed_events` (see
`internal/migrate/migrations/0001_init.sql`). The partial index
`outbox_pending_idx (next_attempt_at) WHERE published_at IS NULL AND dead = false`
serves the relay query.

## Quick start

Requirements: Docker Engine + Compose v2, `make`, `bash`, `curl`, `python3`;
Go 1.23 for running tests without the Go container.

```bash
docker compose up -d --build     # postgres, rabbitmq, migrate, api, relay, consumer, mock-target
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/readyz
curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/outbox?limit=5

make demo                        # runs the acceptance scenarios from scratch, writes docs/demo.log
make test                        # postgres+rabbitmq, gofmt, go vet, go test -race ./...
make lint                        # gofmt + go vet only
make down                        # stop the stack
make clean                       # stop and delete volumes
```

Default host ports: API `8080`, mock-target `9000`, consumer admin `9092`,
relay metrics `9091` (inside compose), PostgreSQL `5432`, RabbitMQ `5672`,
RabbitMQ UI `15672` (`outbox` / `outbox`). Override with `API_PORT`,
`MOCK_TARGET_PORT`, `CONSUMER_ADMIN_PORT`, `POSTGRES_PORT`, `RABBITMQ_PORT`,
`RABBITMQ_MANAGEMENT_PORT`.

API walkthrough:

```bash
# create an order and its order.created event
curl -s -X POST http://localhost:8080/v1/orders \
  -H 'X-Api-Key: demo' -H 'Content-Type: application/json' \
  -d '{"customer_id":"alice","amount_minor":12500}'
# -> 201 {"order":{...,"status":"pending",...},"event_id":"..."}

curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/orders/<order_id>
curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/outbox?limit=20
curl -s -H 'X-Api-Key: demo' http://localhost:8080/v1/dlq?limit=20
curl -s -X POST -H 'X-Api-Key: demo' \
  http://localhost:8080/v1/dlq/<event_id>/redrive
```

## API

All `/v1/*` routes require `X-Api-Key` (keys from `API_KEYS`, demo `demo`);
`/healthz`, `/readyz`, `/metrics` are open. Errors: `{"error":"..."}`.

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/orders` | create an order and its `order.created` outbox row in one transaction |
| GET | `/v1/orders/{id}` | order status (`pending` → `confirmed`) |
| GET | `/v1/outbox?limit=50` | outbox tail: `published_at`, `attempts`, `last_error`, `dead` |
| GET | `/v1/dlq?limit=50` | events marked `dead = true` |
| POST | `/v1/dlq/{event_id}/redrive` | reset `dead/attempts/last_error/published_at` and republish |
| GET | `/healthz`, `/readyz`, `/metrics` | liveness, readiness (PostgreSQL ping), Prometheus |

`POST /v1/orders` accepts `{"customer_id":"alice","amount_minor":12500}`
(non-empty `customer_id` up to 200 chars, `amount_minor > 0`) and returns
`201 {"order":{...},"event_id":"..."}`. Lists return `{"items":[...],"count":N}`
(`limit` 1..500, default 50). Redrive returns `200 {"event":{...}}` or `404` if
no dead event exists.

## How it works

### Relay

1. Reads a candidate batch without locks:
   `WHERE published_at IS NULL AND dead = false AND next_attempt_at <= now()
   ORDER BY id LIMIT $1` (default 100).
2. Each row gets its own short transaction: re-check the row with
   `SELECT ... FOR UPDATE SKIP LOCKED`, publish the envelope
   `{"event_id","event_type","aggregate_type","aggregate_id","occurred_at","payload"}`
   to the topic exchange `events` with routing key = `event_type`, `persistent`,
   `mandatory=true`, `message_id=event_id`, and wait for the publisher confirm.
3. Success → `UPDATE outbox SET published_at = now(), last_error = NULL` + COMMIT.
4. Publish failure (nack, mandatory return, AMQP channel error) →
   `attempts += 1`, `last_error`, `next_attempt_at = now() + backoff`; once
   `attempts >= 5` → `dead = true`. The event is visible in `GET /v1/dlq`.
5. Broker outage (closed connection, timeout, network error, connection-level
   AMQP 320/541) → `ErrUnavailable`: the row transaction is rolled back without
   changing `attempts`/`dead`, and the relay reconnects.

### Consumer

1. Parse the envelope; failure injection (`FAIL_FIRST_N` / `/admin/fail-next`)
   happens before the business transaction.
2. One PostgreSQL transaction:
   `INSERT INTO processed_events(event_id, consumer) ... ON CONFLICT DO NOTHING`;
   0 rows → duplicate, `ack` without calling the target; otherwise
   `UPDATE orders SET status='confirmed'`, HTTP `POST` to `mock-target` with
   `X-Signature: sha256=<hmac>`, and `COMMIT` only after success.
3. Any error rolls back `processed_events` too, so the message is retried.
4. Attempt number = sum of `count` in `x-death` for
   `queue=events, reason=rejected` + 1. While attempt < 5:
   `nack(requeue=false)` → DLX `events.retry` → TTL queue `events.retry.1..3`
   (`5s, 15s, 30s`, the last one loops to itself) → back to `events`;
   best-effort `attempts += 1` and `last_error` in the outbox.
5. On the 5th failure a copy is published to `events.dlq`, then the outbox row
   is marked `dead=true`, `attempts += 1`, `last_error`, and the original
   delivery is acked. If the DLQ publish fails → `nack(requeue=true)` with the
   outbox untouched; if `MarkDead` fails after a successful DLQ publish →
   requeue as well.
6. Redrive resets the outbox row and the relay publishes the event again; the
   copy in `events.dlq` stays as a parking/audit message.

AMQP heartbeat is 5s, `prefetch` is 10. Retry TTLs are deterministic with no
jitter; the `+0..20%` jitter applies only to the relay publish backoff.

### Failure injection (demo)

- Consumer (`CONSUMER_ADMIN_ADDR=:9092`): `POST /admin/fail-next {"count":N}`
  (`N<0` — always fail, `0` — disable), `GET /admin/status`, `GET /healthz`,
  `GET /metrics`; env `FAIL_FIRST_N`.
- Mock-target (`:9000`): `POST /events` (verifies `X-Signature`), `GET /events`,
  `GET /events/{event_id}`, `POST /admin/fail-next`, `POST /admin/reset`,
  `GET /admin/status`, `GET /healthz`, `GET /metrics`.
- Relay (`:9091`): `GET /healthz`, `GET /readyz`, `GET /metrics`.

## Demo

`make demo` runs `scripts/demo.sh`: removes volumes, starts the stack from
scratch (the `outbox-dlq-lab:local` image is built if missing; `DEMO_REBUILD=1`
forces a rebuild) and executes:

1. Happy path: order → outbox → relay → consumer → `confirmed`, one delivery.
2. Two relays at once (`--scale relay=2`): 10 orders, every `delivery_count == 1`.
3. Simulated crash between publish and `UPDATE published_at`: the event is
   delivered twice, but `processed_events` and `mock-target` show one effect.
4. `docker compose stop rabbitmq`: 3 orders are created, the outbox grows with
   `attempts=0`, `dead=false`; after RabbitMQ restarts everything is delivered.
5. `FAIL_FIRST_N=3`: 3 failures, TTL gaps `5s → 15s → 30s`, the 4th attempt
   succeeds and the order becomes `confirmed`.
6. 5 failures → `dead=true` + `events.dlq` → `GET /v1/dlq` → redrive → success.
7. Metrics snapshot from `/metrics`.

Full output of the last run: [`docs/demo.log`](docs/demo.log). It was captured
with ports `18081/19001/19093` because 8080 and 9000 were busy on that host;
the defaults are 8080/9000/9092.

## Tests and CI

```bash
make test    # stops app containers, starts postgres+rabbitmq, runs gofmt/vet + go test -race ./...
make lint    # gofmt + go vet without Docker
```

Integration tests (`internal/integration`) run against **real PostgreSQL 16 and
RabbitMQ 3.13** (`TEST_DATABASE_URL`, `TEST_RABBITMQ_URL`): a unique queue
prefix per test, shortened TTLs, and broker outage simulated by a TCP proxy in
front of the real RabbitMQ. Covered: atomic order+outbox and rollback,
concurrent relays (`delivery_count=1`), crash between publish and mark, broker
outage, `FAIL_FIRST_N=3` with growing intervals, 5 failures → DLQ → redrive,
relay backoff/jitter, DLQ publish and `MarkDead` failures, migration
idempotency, plus unit tests for domain, broker and mock-target.

CI (`.github/workflows/ci.yml`): `gofmt`, `go vet`, `staticcheck` (v0.5.1),
`go test -race ./...`, `go build ./...`, Docker image build, `uid=10001` check,
`docker compose config`, `gitleaks`.

## Trade-offs and limitations

**Why outbox instead of `INSERT` + publish.** With dual-write a process can
crash between the order commit and the publish (order exists, event is lost
forever) or between publish and commit (event about a non-existent order); if
RabbitMQ is down, the request either fails or loses the event. Outbox writes
business data and the intent to publish in one transaction, and the relay
delivers it at-least-once.

**Outbox vs CDC / Debezium.** Outbox keeps an explicit table and event format
in code with minimal infrastructure, but pays for polling and database load
(index, `UPDATE`, autovacuum). CDC streams the WAL with lower latency, but adds
Kafka Connect/replication slots, turns the DB schema into a contract and
complicates transformations and operations.

**Ordering by `aggregate_id`.** The demo uses one `events` queue and one
consumer, so publish order is preserved. Multiple consumers, TTL retries and
redrive can reorder events. Strict per-aggregate ordering requires routing key =
`aggregate_id` (or partitioned queues), one consumer per partition
(`x-single-active-consumer`) and per-aggregate retries/locking.

**At-least-once vs exactly-once.** The relay is at-least-once: a crash between
publish and committing `published_at` republishes the event. The consumer makes
effects idempotent in PostgreSQL via `processed_events` keyed by
`(event_id, consumer)`; changing `CONSUMER_NAME` causes reprocessing. The
external HTTP call runs before `COMMIT`, so a crash after the target succeeded
but before commit repeats the call — `mock-target` counts deliveries per
`event_id` and does not suppress duplicates, illustrating at-least-once; a
production receiver must deduplicate itself. End-to-end exactly-once without an
idempotent receiver is impossible.

**10,000 events/s.** This reference implementation publishes and confirms
one message at a time. At that rate you need batched confirms, several relay
instances and 500–1000-row batches, outbox partitioning and retention of
published rows, a separate database/schema, quorum queues and multiple
channels, a consumer worker pool/batched acks, `processed_events` retention,
idempotent external calls, lag/queue/retry/DLQ metrics and alerts, and likely a
move to CDC.

**Reference limitations:** one event type and one queue; outbox is never
pruned; redrive keeps the parking copy in `events.dlq`; mock-target state is
in-memory; graceful shutdown is implemented but not covered by a dedicated
automated test; single static API key with no RBAC/rate limit; no TLS; event
ordering is guaranteed only with one consumer and one queue.

## Configuration

The full list is in [`.env.example`](.env.example).

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgres://outbox:outbox@localhost:5432/outbox_lab?sslmode=disable` | PostgreSQL |
| `RABBITMQ_URL` / `RABBITMQ_TOPOLOGY_PREFIX` | `amqp://outbox:outbox@localhost:5672/` / empty | RabbitMQ and name prefix (tests) |
| `API_ADDR` / `API_KEYS` | `:8080` / `demo` | API address and comma-separated keys |
| `RELAY_METRICS_ADDR` / `RELAY_RECONNECT_INTERVAL` | `:9091` / `1s` | relay health/metrics and reconnect delay |
| `OUTBOX_BATCH_SIZE` / `OUTBOX_POLL_INTERVAL` | `100` / `500ms` | batch size and poll interval |
| `OUTBOX_MAX_ATTEMPTS` / `OUTBOX_BACKOFF_BASE` / `OUTBOX_PUBLISH_TIMEOUT` | `5` / `1s` / `5s` | attempts to `dead`, backoff base, confirm timeout |
| `CONSUMER_NAME` | `orders-consumer` | consumer name in `processed_events` |
| `CONSUMER_ADMIN_ADDR` / `CONSUMER_PREFETCH` | `:9092` / `10` | admin/health/metrics and QoS prefetch |
| `CONSUMER_MAX_ATTEMPTS` / `RETRY_TTLS` | `5` / `5s,15s,30s` | attempts before DLQ and retry queue TTLs |
| `FAIL_FIRST_N` | `0` | first N consumer deliveries fail |
| `MOCK_TARGET_ADDR` / `MOCK_TARGET_URL` | `:9000` / `http://localhost:9000/events` | receiver address and URL |
| `MOCK_TARGET_TIMEOUT` / `WEBHOOK_SECRET` | `5s` / `demo-webhook-secret` | call timeout and HMAC-SHA256 secret |
| `LOG_LEVEL` / `SHUTDOWN_TIMEOUT` | `info` / `10s` | logging and graceful shutdown |

## Project layout

```text
cmd/            api, relay, consumer, mock-target, migrate
internal/       broker, config, consumer, domain, httpapi, integration,
                logging, metrics, migrate, mocktarget, relay, store
scripts/        demo.sh, test.sh
docs/demo.log   output of the last successful demo
```

## License

[MIT](LICENSE).
