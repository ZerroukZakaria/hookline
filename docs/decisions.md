# Design decisions

Short records of the choices that shape Hookline, and why. Each entry states the
trade-off, not only the choice.

## Delivery semantics

### 1. At-least-once delivery, no ordering
An HTTP request that times out may or may not have been processed, so
exactly-once delivery over HTTP is impossible. Hookline retries, and consumers
dedupe on the event id (sent in the `Hookline-Event-Id` header and in the body).
Per-endpoint ordering would force serial delivery and cap throughput, so it is
not promised.

### 2. Postgres is the queue
Deliveries are claimed with `FOR UPDATE SKIP LOCKED`. One datastore, and
enqueueing is transactional with the event insert. The cost is a throughput
ceiling of a single Postgres and polling latency (see decision 20).

### 3. Leases instead of a reaper; the HTTP call happens outside any transaction
"In flight" is not a state: it is `locked_until > now()`. One statement selects
due rows (skipping locked ones), sets the lease and bumps `attempt_count`. A
crashed worker's deliveries become claimable again when the lease expires, so
there is no recovery process to run or to fail. The request itself runs with no
transaction open, because holding row locks across a slow remote call is the
classic queue mistake. All scheduling uses the database clock, never a worker's.

### 4. Fencing with `attempt_count`; the attempt is recorded even when the lease was lost
Every claim increments `attempt_count`, and completing a delivery is guarded by
`WHERE attempt_count = <the claimed value> AND state = 'pending'`. A worker whose
lease expired and was re-claimed updates zero rows and gets `ErrLeaseLost`: it
cannot overwrite a newer claim or a finished delivery. The HTTP request really
happened, so its attempt row is still written (when the delivery still exists).
A worker killed mid-attempt leaves a gap in the attempt numbers, which is honest
information about what happened.

### 5. Fan-out at ingest time
One delivery row per matching, enabled endpoint is created in the same
transaction as the event (a single `INSERT ... SELECT`). An event can never exist
without its deliveries, and endpoints added later do not receive old events. The
cost is write amplification for applications with many endpoints.

### 6. Idempotent ingestion
`Idempotency-Key` is required. The fingerprint is the SHA-256 of the raw request
body, so the same JSON with different whitespace or key order counts as a
different request (422). Races are handled with `INSERT ... ON CONFLICT DO
NOTHING`, because a unique-violation error would abort the transaction. New
events return 201, replays 200.

### 7. Payloads are stored as `jsonb`, so delivered bodies are normalized
Delivered bodies are normalized JSON, not byte-identical to what the producer
sent. We sign exactly the bytes we send.

## Security

### 8. API keys: random, SHA-256, shown once
Keys are 32 random bytes, stored as plain SHA-256 (nothing to brute-force, and
every request needs a fast lookup). Unknown and revoked keys return the same 401
message.

### 9. Endpoint secrets are stored in plaintext (v1 limitation)
HMAC signing needs the original value, so it cannot be hashed like API keys.
Encryption at rest with a key from the environment is a v2 item.

### 10. Tenant isolation lives in the SQL
Every query filters by `application_id`. Another tenant's ids return 404, never
403, so ids cannot be probed. A malformed id is also a 404.

### 11. SSRF: refuse non-public addresses at connect time
URL validation at registration is string-level only (https required, no
credentials). The real protection is a `net.Dialer` `Control` hook that checks
the resolved numeric address on every connection attempt, so DNS rebinding and
names like `localhost` are covered. Blocked: loopback, private, link-local
(including the cloud metadata address), CGNAT, multicast, unspecified, reserved,
and IPv4-embedding IPv6 forms. Proxy environment variables are ignored. A
blocked destination is an ordinary failed attempt (it retries, then dead-letters,
and counts toward the circuit breaker). Not covered: Teredo (2001::/32).
`HOOKLINE_ALLOW_PRIVATE_TARGETS` turns the guard off for local development only.

### 12. Signing scheme
`Hookline-Signature: v1=<hex HMAC-SHA256(secret, "<timestamp>.<body>")>` with a
fresh `Hookline-Timestamp` on every attempt. Signing the timestamp lets receivers
reject replays; verification uses a constant-time comparison. The header format
leaves room for several space-separated signatures (secret rotation).

### 13. Redirects are not followed
A redirect could bypass URL validation, so a 3xx counts as a failed attempt.

### 14. Remote text is sanitized before it is stored
Response snippets and error messages are cut to a fixed size on a character
boundary, with invalid UTF-8 replaced and NUL bytes removed. Otherwise a hostile
or buggy receiver could make the attempt insert fail, so the delivery would never
be marked complete and would be redelivered forever to a receiver that answered
200 every time.

## Reliability

### 15. Retries: equal-jitter exponential backoff, a maximum, then dead-letter
After failed attempt *n* the delay is a random value in `[d/2, d]` with
`d = min(cap, base * 2^(n-1))`. Jitter spreads retries; the lower bound avoids
near-zero delays. After the maximum number of attempts the delivery becomes
`dead` instead of retrying forever.

### 16. Replay keeps attempt numbers unique through `replay_base`
Attempt numbers are unique per delivery (a database constraint), so a replay
cannot reset `attempt_count`. `replay_base` stores the count at the last replay,
and the retry budget is counted as `attempt - replay_base`. The API shows the
cumulative `attempt_count`.

### 17. Shutdown and timing
On SIGTERM a worker stops claiming and lets in-flight deliveries finish. The send
and the write that records its result use a context detached from cancellation,
so a delivery that succeeded is not lost to a timing accident. The lease must be
at least twice the delivery timeout, enforced at startup.

### 18. Circuit breaker in Postgres
Per-endpoint `consecutive_failures` and `paused_until` live in the database, so
the breaker works across workers with no coordination. A failed attempt
increments the counter and, at the threshold, pauses the endpoint; the claim
query skips paused endpoints, so a paused endpoint burns no attempt budget. A
success resets the counter, written only when it is above zero so healthy
endpoints take no extra writes. Only results that were actually applied count (a
lease-lost result never does). Known limitations: when a pause ends, every due
delivery of that endpoint becomes claimable at once (a burst of probes, not a
single half-open probe); and deleting an endpoint while one of its deliveries is
being completed can, rarely, deadlock in Postgres (the loser is retried after its
lease).

## Operations

### 19. Observability
Request ids are generated server-side only and returned in `X-Request-Id`; one
access-log line per request carries the route pattern (not the raw path with
ids), never headers or query strings. `/metrics` is Prometheus text on a
separate, unauthenticated listener that is off unless `HOOKLINE_METRICS_ADDR` is
set, so it never shares the public port. Queue gauges come from one cheap query
per scrape that touches only pending deliveries. End-to-end latency is not a
metric: the benchmark computes it from database timestamps, which avoids clock
skew between workers.

### 20. Poll every 200 ms with jitter; LISTEN/NOTIFY is future work
With idle workers, delivery latency is roughly the poll interval divided by the
number of workers. Measured with 10 workers at 200 deliveries/s: median
end-to-end latency 0.141 s at a 1 s poll interval versus 0.022 s at 100 ms. The
default is 200 ms, a middle point, with each idle sleep randomized by +/-50% so
workers started together do not poll in lockstep. LISTEN/NOTIFY would remove the
polling floor entirely and is the natural next step if sub-100 ms latency matters.

### 21. Standard library first, no ORM, separate migrations
`net/http` (ServeMux), `log/slog` and `pgx` with plain SQL. A handful of tables
with specific locking queries is a poor fit for an ORM. `hookline migrate` is its
own command and compose service, never run implicitly at API startup, which avoids
races once several instances run.

## Known gaps

- No retention or cleanup of old deliveries and attempts.
- A delivery that crashes the worker on every claim never reaches a completion
  path, so it never goes `dead`.
- No HTTP request metrics (the access log has the data).
- `GET /v1/deliveries` joins `events`; fine at this scale, to be revisited with
  retention.
- The claim query scans past a large backlog of paused or disabled endpoints.
- The access log is not written when a handler panics.