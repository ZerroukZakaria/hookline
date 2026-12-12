# Benchmarks

Single-machine measurements of Hookline's throughput and delivery latency. They show how the system behaves on one box with Postgres as the queue, not production capacity.

## Setup

- AMD Ryzen 5 5500, 12 logical processors, 15.9 GB RAM, Windows
- PostgreSQL 17 in Docker Desktop
- API, workers, load generator and database all on the same machine, over loopback
- Receiver is an in-process sink that always returns 200 and does not verify signatures, so these numbers measure Hookline, not a slow consumer
- 2000 events, each fanned out to 2 endpoints (4000 deliveries), sent by 16 concurrent clients as fast as possible
- Worker poll interval 1 s; database pool sized `workers + 4`
- One run per row, on a freshly created database. Run-to-run variation was not measured; a repeat of the 1-worker case differed by roughly 10%.

## Saturation: how fast can it drain a burst?

| run | ingest ev/s | ingest p50 / p95 / p99 (ms) | delivered | deliveries/s | e2e p50 / p95 / p99 (s) | dead |
|---|---|---|---|---|---|---|
| workers=1 poll=1s | 1251 | 12.0 / 16.0 / 21.0 | 4000 | 79 | 27.111 / 48.303 / 49.913 | 0 |
| workers=5 poll=1s | 1014 | 15.0 / 26.0 / 31.0 | 4000 | 315 | 5.706 / 10.244 / 10.649 | 0 |
| workers=10 poll=1s | 1037 | 15.0 / 21.0 / 34.5 | 4000 | 550 | 3.162 / 5.168 / 5.344 | 0 |
| workers=20 poll=1s | 890 | 17.0 / 29.0 / 40.5 | 4000 | 825 | 2.114 / 2.688 / 2.719 | 0 |

In every run the receiver saw exactly as many requests as there were deliveries, and nothing went dead.

**Reading the numbers**

- Delivery throughput scales with workers but sublinearly: 4.0x at 5 workers, 7.0x at 10 and 10.4x at 20 (efficiency 80%, 70%, 52%). No ceiling was reached at 20 workers.
- Ingest slows as workers are added (1251 to 890 events/s), because the API and the workers share one database.
- In these runs the end-to-end latency is queue wait: all 4000 deliveries are enqueued in about 2 seconds and then drained, so latency tracks drain time. It is not the cost of delivering one webhook.

## Latency at a steady rate

When the system is not saturated, latency is dominated by how often idle workers poll. With 10 workers at a steady 100 events/s (200 deliveries/s):

| poll interval | e2e p50 | p95 | p99 | max |
|---|---|---|---|---|
| 1 s | 0.141 s | 0.304 s | 0.449 s | 0.486 s |
| 100 ms | 0.022 s | 0.038 s | 0.046 s | 0.076 s |

Rule of thumb: idle pickup latency is about the poll interval divided by the number of workers. The default poll interval is 200 ms with jittered idle sleeps.

## Reproduce

```powershell
. .\dev.ps1
.\scripts\bench.ps1 -Events 2000
```

Run it in a fresh database and do not interrupt it: endpoints from earlier runs would otherwise accumulate and inflate the delivery count.

## Limits of these results

- One machine, loopback network, always-200 receiver: no real network latency, no slow or failing consumers.
- No signature verification on the receiving side.
- Single runs, no confidence intervals.
- Postgres is both the queue and the store, so queue throughput is bounded by what one database can do.