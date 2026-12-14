# Hookline: case study

A webhook delivery service in Go and PostgreSQL. Applications send events through an API, and Hookline delivers them to registered HTTP endpoints with signing, retries, a circuit breaker and a dead-letter state.

## Problem

Delivering a webhook sounds simple until the receiver is slow, down, or malicious, and until your own workers crash mid-delivery. Hookline focuses on the hard parts: delivering at least once without losing events, surviving worker crashes, and not being turned into an attack tool against internal networks.

Semantics are explicit: at-least-once delivery, no ordering guarantee, idempotent ingestion. Multi-region, billing and a user system are non-goals.

## Architecture

- **API process**: authenticates apps, ingests events idempotently, manages endpoints.
- **Worker process**: claims due deliveries, signs and sends them, records every attempt.
- **PostgreSQL** is the only infrastructure dependency and doubles as the queue.
- Stdlib `net/http`, `log/slog`, `pgx/v5` with plain SQL, embedded goose migrations, Prometheus metrics.

## Key engineering challenges

**Leases and fencing.** Workers claim deliveries under a time-limited lease. A worker that stalls or crashes loses its lease, and another worker takes over. Fencing stops the old worker from recording a stale result after that.

**Idempotent ingest race.** Two concurrent requests with the same idempotency key must produce one event. The uniqueness guarantee is enforced in the database, not in application code.

**SSRF protection at dial time.** Endpoint URLs are validated when the connection is made, not only when they are registered, so DNS tricks cannot point a delivery at a private address.

**Circuit breaker in Postgres.** Failing endpoints are tripped and probed again later. Breaker state lives in the database, so it survives restarts and is shared by all workers.

**Chaos test.** A test that kills workers and disturbs the system during delivery and then checks the delivery guarantees.

## Results

Measured on an AMD Ryzen 5 5500 (12 logical processors, 15.9 GB RAM) with Postgres 17 in Docker Desktop and a loopback always-200 sink, without signature verification on the receiver. Single runs of 2000 events fanned out to 2 endpoints (4000 deliveries), poll interval 1 s.

| Workers | Deliveries/s | Scaling vs 1 worker | Ingest events/s | Delivered / dead |
|---|---|---|---|---|
| 1 | 79 | 1.0x | 1251 | 4000 / 0 |
| 5 | 315 | 4.0x | 1014 | 4000 / 0 |
| 10 | 550 | 7.0x | 1037 | 4000 / 0 |
| 20 | 825 | 10.4x | 890 | 4000 / 0 |

At a steady 200 deliveries/s with 10 workers, end-to-end latency was p50 0.141 s, p99 0.449 s with a 1 s poll interval, and p50 0.022 s, p99 0.046 s with a 100 ms poll interval.

Delivery throughput scales sublinearly because the workers and the API share one database; ingest throughput fell from 1251 to 890 events/s as workers were added. In the saturated runs, the end-to-end figure is queue wait rather than delivery time. Idle delivery latency is roughly the poll interval divided by the number of workers. Full methodology and limits: [docs/benchmarks.md](benchmarks.md).

## Limitations

Postgres as a queue bounds throughput. There is no ordering and no multi-region support. The demo runs locally via Docker Compose rather than on free hosting, because free tiers sleep or expire databases and workers could not retry reliably.

## Links

Repository and README: https://github.com/ZerroukZakaria/hookline