# Hookline

[![CI](https://github.com/ZerroukZakaria/hookline/actions/workflows/ci.yml/badge.svg)](https://github.com/ZerroukZakaria/hookline/actions/workflows/ci.yml)

A webhook delivery service written in Go on top of PostgreSQL. Applications
register endpoints and send events; Hookline signs each event, delivers it to
every subscribed endpoint, retries failures with exponential backoff, and keeps
a full history of every attempt.

It is a portfolio project built to show how to design a small queue-backed
service honestly: the interesting parts are the delivery guarantees, the failure
handling and the tests that try to break them, not the CRUD around them.

## What it does

- **At-least-once delivery** with exponential backoff and jitter, a maximum
  number of attempts, then a dead-letter state with a manual replay endpoint.
- **Idempotent ingestion**: an `Idempotency-Key` header is required; retries of
  the same request return the original event instead of a duplicate.
- **Signed requests**: `HMAC-SHA256` over `timestamp.body`, a fresh timestamp on
  every attempt, so receivers can verify authenticity and reject replays.
- **Postgres as the queue** (`FOR UPDATE SKIP LOCKED`) with leases and fencing, so
  workers can crash or stall at any point without losing or corrupting a delivery.
- **SSRF protection** at connect time, **per-endpoint circuit breaker**, per-tenant
  isolation, Prometheus metrics, structured access logs with request ids.
- A **chaos test** (kills workers and Postgres mid-run) and a **load benchmark**.

## Architecture

```mermaid
flowchart LR
    P[Producer] -->|POST /v1/events<br/>Idempotency-Key| API[Hookline API]
    API -->|one transaction:<br/>event + one delivery per endpoint| PG[(PostgreSQL)]
    W1[Worker] -->|claim: FOR UPDATE SKIP LOCKED<br/>+ lease| PG
    W2[Worker] -->|claim| PG
    W1 -->|signed POST| R1[Endpoint A]
    W2 -->|signed POST| R2[Endpoint B]
    W1 -->|record attempt<br/>fenced by attempt_count| PG
```

One binary, several modes: `hookline api`, `hookline worker`, `hookline all`
(both, for small deployments), `hookline migrate`, `hookline app create`.

Key ideas (details and trade-offs in [`docs/decisions.md`](docs/decisions.md)):

1. An event and its deliveries are created in **one transaction**; an event can
   never exist without them.
2. A worker **claims** a delivery with one statement that also sets a lease and
   bumps `attempt_count`. The HTTP call happens with **no transaction open**.
3. Recording the result is **fenced** by `attempt_count`: a worker that stalled
   past its lease cannot overwrite a newer claim.
4. A crashed worker needs no recovery process: its lease simply expires.

## Try it

Requires Docker. This starts Postgres, runs the migrations, and starts the API
and a worker. The demo settings below allow plain-http and private targets so the
bundled receiver (on the compose network) can be used; production keeps both off.

```bash
export HOOKLINE_ALLOW_HTTP_ENDPOINTS=true HOOKLINE_ALLOW_PRIVATE_TARGETS=true
docker compose up -d --build

# Create an application; the API key is printed once.
docker compose run --rm api app create --name demo
export KEY=hl_...            # paste the key

# Register an endpoint that points at the demo receiver; note the returned secret.
curl -s -X POST localhost:8080/v1/endpoints \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://receiver:9000/hook"}'

# Start the receiver with that secret.
export HOOKLINE_RECEIVER_SECRET=whsec_...
docker compose --profile demo up -d receiver

# Send an event.
curl -s -X POST localhost:8080/v1/events \
  -H "Authorization: Bearer $KEY" -H "Idempotency-Key: order-1001" \
  -H "Content-Type: application/json" \
  -d '{"type":"order.created","payload":{"order_id":1001}}'

# What happened?
curl -s localhost:8080/v1/deliveries -H "Authorization: Bearer $KEY"
curl -s localhost:9000/stats
docker compose logs receiver --tail 5
```

Sending the same event again with the same `Idempotency-Key` returns the
original event (HTTP 200 instead of 201); the same key with a different body is
rejected with 422.

## API

All `/v1` routes need `Authorization: Bearer <api key>`; every query is scoped to
the key's application, and another tenant's ids return 404.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/endpoints` | Register an endpoint; the signing secret is returned **once** |
| `GET` | `/v1/endpoints`, `/v1/endpoints/{id}` | List / read (includes circuit-breaker state) |
| `PATCH` | `/v1/endpoints/{id}` | Change `url`, `event_types` or `enabled` |
| `DELETE` | `/v1/endpoints/{id}` | Delete (also deletes its delivery history; disable instead to keep it) |
| `POST` | `/v1/events` | Ingest an event (`Idempotency-Key` required; 201 new, 200 replay) |
| `GET` | `/v1/events/{id}` | Event with its payload and deliveries |
| `GET` | `/v1/deliveries?state=&limit=` | List deliveries (`pending`, `delivered`, `dead`) |
| `GET` | `/v1/deliveries/{id}` | One delivery with every attempt |
| `POST` | `/v1/deliveries/{id}/replay` | Give a dead delivery a fresh retry budget (409 otherwise) |
| `GET` | `/healthz`, `/readyz` | Liveness and readiness (no auth) |

Errors are always `{"error": {"code": "...", "message": "..."}}`.

## What receivers get

```
POST <endpoint url>
Content-Type: application/json
Hookline-Event-Id:   <event id>
Hookline-Event-Type: order.created
Hookline-Timestamp:  <unix seconds, fresh on every attempt>
Hookline-Signature:  v1=<hex HMAC-SHA256(secret, "<timestamp>.<body>")>

{"id":"...","type":"order.created","created_at":"...","data":{...your payload...}}
```

Verify the signature over the **raw** body, reject old timestamps, and dedupe on
the event id (delivery is at-least-once):

```js
const crypto = require("crypto");

function verify(secret, timestamp, signatureHeader, rawBody, toleranceSec = 300) {
  if (Math.abs(Date.now() / 1000 - Number(timestamp)) > toleranceSec) return false;
  const expected = "v1=" + crypto.createHmac("sha256", secret)
    .update(`${timestamp}.${rawBody}`).digest("hex");
  return signatureHeader.split(" ").some((s) =>
    s.length === expected.length && crypto.timingSafeEqual(Buffer.from(s), Buffer.from(expected)));
}
```

A `2xx` response means delivered; anything else (including a redirect, a timeout
or a refused connection) is a failed attempt.

## Delivery semantics and reliability

- **At-least-once, no ordering.** Exactly-once over HTTP is impossible, and
  per-endpoint ordering would force serial delivery.
- **Retries**: after failed attempt *n*, wait a random time in `[d/2, d]` where
  `d = min(cap, base * 2^(n-1))`. After the maximum number of attempts the
  delivery is `dead`; `POST .../replay` revives it with a fresh budget.
- **Circuit breaker** (per endpoint, stored in Postgres): after a number of
  consecutive failures the endpoint is paused for a while, so an outage does not
  burn every delivery's retry budget.
- **SSRF guard**: the destination address is checked at connect time, after DNS
  resolution, so DNS rebinding and `localhost` are covered. Loopback, private,
  link-local (cloud metadata), CGNAT and similar ranges are refused. Proxy
  environment variables are ignored and redirects are not followed.
- **Graceful shutdown**: in-flight deliveries finish and their results are
  recorded; anything unfinished is re-claimed after its lease expires.

## Testing

```bash
go test ./...        # unit tests plus integration tests against real Postgres (needs Docker)
```

The store tests run against throwaway Postgres containers (Testcontainers),
including races: concurrent claimers must never receive the same delivery, and
concurrent identical ingest requests must create exactly one event.

**Chaos test** (`scripts/chaos.ps1`, Windows PowerShell): ingests events for a
reliable and a flaky endpoint, then keeps killing and restarting workers, kills
all workers at once and restarts Postgres, and finally checks that every event
has all its deliveries, nothing is left pending, every delivery is `delivered` or
`dead`, and every delivered one was acknowledged by the receiver. It also reports
duplicate acknowledgements, which is at-least-once delivery at work.

## Performance

Measured on one machine (AMD Ryzen 5 5500, 12 logical processors, 15.9 GB RAM,
Postgres 17 in Docker Desktop, loopback receiver, so these are upper bounds, not
production figures). Single runs, 2,000 events fanned out to 2 endpoints
(4,000 deliveries), 16 ingest clients, poll interval 1 s unless stated.
Reproduce with `scripts/bench.ps1`; methodology and limits in
[`docs/benchmarks.md`](docs/benchmarks.md).

| Scenario | Result |
|---|---|
| Ingest, 16 clients | 890 to 1,251 events/s (API p50 12 to 17 ms, p99 21 to 41 ms); slower with more workers because API and workers share the database |
| Saturated delivery, 1 worker | 79 deliveries/s |
| Saturated delivery, 5 workers | 315 deliveries/s |
| Saturated delivery, 10 workers | 550 deliveries/s |
| Saturated delivery, 20 workers | 825 deliveries/s |
| 10 workers at 200 deliveries/s, poll interval 1 s | end-to-end latency p50 0.141 s, p99 0.449 s |
| 10 workers at 200 deliveries/s, poll interval 100 ms | end-to-end latency p50 0.022 s, p99 0.046 s |

Delivery throughput scales sublinearly (80%, 70% and 52% efficiency at 5, 10 and
20 workers) because all workers and the API contend for one Postgres. In the
saturated runs, end-to-end latency is queue wait, not the cost of one delivery.
Idle workers poll the database, so latency is roughly the poll interval divided
by the number of workers; the default is 200 ms (with jitter). Listening with
`LISTEN/NOTIFY` instead of polling is the obvious next step.

## Configuration

All settings are environment variables.

| Variable | Default | Meaning |
|---|---|---|
| `HOOKLINE_DATABASE_URL` | required | Postgres connection URL (`pool_max_conns` tunes the pool) |
| `HOOKLINE_HTTP_ADDR` | `:8080` | API listen address |
| `HOOKLINE_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `HOOKLINE_METRICS_ADDR` | off | e.g. `127.0.0.1:9090`; serves `/metrics` on a separate, unauthenticated listener |
| `HOOKLINE_ALLOW_HTTP_ENDPOINTS` | `false` | Accept `http://` endpoint URLs (development only) |
| `HOOKLINE_ALLOW_PRIVATE_TARGETS` | `false` | Disable the SSRF guard (development only) |
| `HOOKLINE_WORKER_CONCURRENCY` | `10` | Delivery goroutines per worker process |
| `HOOKLINE_DELIVERY_TIMEOUT` | `10s` | HTTP timeout per attempt |
| `HOOKLINE_LEASE_DURATION` | `30s` | Must be at least twice the delivery timeout |
| `HOOKLINE_POLL_INTERVAL` | `200ms` | Average idle pause between claim attempts |
| `HOOKLINE_RETRY_BASE` / `HOOKLINE_RETRY_CAP` | `10s` / `1h` | Backoff base and ceiling |
| `HOOKLINE_MAX_ATTEMPTS` | `10` | Attempts before a delivery is dead |
| `HOOKLINE_BREAKER_THRESHOLD` / `HOOKLINE_BREAKER_PAUSE` | `5` / `1m` | Circuit breaker (`0` threshold disables it) |

Metrics: `hookline_delivery_attempts_total{outcome}`,
`hookline_delivery_attempt_duration_seconds`, `hookline_deliveries_pending`,
`hookline_deliveries_due`, `hookline_deliveries_in_flight`,
`hookline_oldest_due_age_seconds`, `hookline_endpoints_circuit_open`.

## Limitations (on purpose, and documented)

- Endpoint signing secrets are stored in plaintext (HMAC needs the original
  value); encrypting them at rest is future work.
- Payloads are stored as `jsonb`, so delivered bodies are normalized JSON, not
  byte-identical to what the producer sent. The idempotency fingerprint is the raw
  request body, so the same JSON with different whitespace is a different request.
- No retention: old deliveries and attempts are never deleted.
- A delivery that crashes a worker on every claim never reaches a completion path,
  so it is never marked dead.
- When a circuit-breaker pause ends, all due deliveries of that endpoint become
  claimable at once (a burst of probes rather than one).
- No pagination on endpoint lists (capped at 100); no per-tenant rate limiting.
- `/metrics` is unauthenticated, so bind it to a private address.

More in [`docs/decisions.md`](docs/decisions.md).

## Project layout

```
cmd/hookline      the service (api, worker, all, migrate, app create)
cmd/receiver      demo receiver: verifies signatures, can fail on purpose, GET /stats
cmd/loadgen       load generator used by scripts/bench.ps1
internal/api      HTTP handlers, auth middleware, access log
internal/store    all SQL: ingest, claim/complete, endpoints, breaker, queue stats
internal/worker   the claim -> send -> record loop
internal/delivery one delivery attempt, backoff policy, SSRF guard
internal/signing  signature creation and verification
internal/metrics  Prometheus metrics
internal/config   environment configuration and validation
scripts           dev, end-to-end, chaos and benchmark scripts (PowerShell)
docs              design decisions, benchmarks, case study
```

## Development (Windows PowerShell)

```powershell
. .\dev.ps1                       # env vars + Postgres for local runs
go run ./cmd/hookline migrate
go run ./cmd/hookline             # API
go test ./...
. .\scripts\e2e.ps1               # helpers: Start-Api, Start-Worker, New-Endpoint, Send-Event, ...
.\scripts\chaos.ps1               # chaos test
.\scripts\bench.ps1               # load benchmark
```