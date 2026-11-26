# Design decisions

Short records of the choices that shape Hookline, and why.

## Delivery semantics
**At-least-once, no ordering.** An HTTP request that times out may or may not have been processed, so exactly-once is impossible. We retry, and consumers dedupe on the event id. Per-endpoint ordering would force serial delivery and cap throughput, so it is not promised.

## Postgres is the queue
Deliveries are claimed with `FOR UPDATE SKIP LOCKED`. One datastore, and enqueueing is transactional with the event insert. The costs are a throughput ceiling of a single Postgres and polling latency.

## Leases instead of a reaper
"In flight" is not a state: it is `locked_until > now()`. A crashed worker's deliveries become claimable again when the lease expires, so there is no recovery process to run or to fail.

## Fan-out at ingest time
One delivery row per matching, enabled endpoint is created in the same transaction as the event. An event can never exist without its deliveries, and endpoints added later do not receive old events. The cost is write amplification for applications with many endpoints.

## Idempotent ingestion
`Idempotency-Key` is required. The fingerprint is the SHA-256 of the raw request body, so the same JSON with different whitespace counts as a different request (422). Races are handled by `INSERT ... ON CONFLICT DO NOTHING` rather than catching a unique violation, which would abort the transaction. New events return 201, replays 200.

## jsonb normalization
Payloads are stored as `jsonb`, so delivered bodies are normalized JSON and not byte-identical to what the producer sent. We sign exactly what we send.

## API keys
Random 32-byte keys, stored as plain SHA-256 (nothing to brute-force, and every request needs a fast lookup). Shown once. Unknown and revoked keys return the same 401.

## Endpoint secrets are stored in plaintext (v1 limitation)
HMAC signing needs the original value, so it cannot be hashed. Encryption at rest with a key from the environment is a v2 item.

## Tenant isolation lives in the SQL
Every query filters by `application_id`. Another tenant's ids return 404, never 403, so ids cannot be probed.

## Endpoint deletion cascades
Deleting an endpoint deletes its delivery history. Disabling it is the non-destructive option.

## URL validation is string-level
https only (http behind a dev flag), no credentials. This does not stop requests to private addresses; that check happens at delivery time (SSRF guard, milestone 4).

## Standard library first
`net/http` ServeMux, `slog` and `pgx` with plain SQL, no ORM or router framework. A handful of tables with specific locking queries is a poor fit for an ORM.

## Migrations are a separate step
`hookline migrate` runs as its own command and compose service, never implicitly at API startup. This avoids races once several instances run.