# Reliable Webhook Processor

A NestJS API that accepts webhooks and persists them, PostgreSQL-backed background workers that process them with retries, leases and crash recovery, and a Next.js operations page.

## Quick start

```bash
docker compose up --build
```

That starts Postgres, a one-shot migration job, the API, **two worker containers** (`surpluss-worker-1`, `surpluss-worker-2`) and the ops page. No `.env` file or other setup is needed.

| What | Where |
|---|---|
| API | http://localhost:3000 |
| Operations page | http://localhost:3001 |
| Postgres | `localhost:5433` (user `webhook_user`, password `local_dev_password`, db `webhook_db`) |

Postgres is published on **5433** so it doesn't clash with a local Postgres on 5432.

```bash
curl -i -X POST http://localhost:3000/webhooks -H "content-type: application/json" \
  -d '{"eventId":"evt_123","type":"order.created","data":{"orderId":"ORD-1001","customerId":"CUS-42","simulate":"fail_then_succeed:2"}}'
```

(On Windows PowerShell use `curl.exe`, or run the demo commands below, which work in any shell.)

### API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/webhooks` | Persist an event, then return `202 Accepted` (`{ accepted, eventId, duplicate }`) |
| `GET` | `/events?status=&limit=` | Newest events, each with its attempt history |
| `GET` | `/events/:eventId` | One event, its attempts and its `processed_orders` row(s) |
| `POST` | `/events/:eventId/retry` | Manual retry of a `FAILED` event (`409` otherwise) |
| `GET` | `/stats` | Counts by status, `processed_orders` count, events in flight and their owners |

## Demonstration scenarios

Each scenario sends its own uniquely named events, waits for them to finish, prints the attempt history and ends with a `RESULT: PASS/FAIL` line. Run them while the stack is up:

```bash
docker compose exec api node dist/cli/demo.js duplicate   # same eventId x25, 20 of them simultaneous -> 1 processed_orders row
docker compose exec api node dist/cli/demo.js temporary   # fail_then_succeed:2 -> FAILED, FAILED, SUCCEEDED
docker compose exec api node dist/cli/demo.js permanent   # always_fail -> 5 attempts, FAILED, then checks retries really stopped
docker compose exec api node dist/cli/demo.js parallel    # 8 x slow:5 finish in ~5s, spread across both workers
docker compose exec api node dist/cli/demo.js crash       # slow:30; prints the `docker kill` to run; watches another worker recover it
docker compose exec api node dist/cli/demo.js awkward     # fail_then_succeed:50 (above the cap) and slow:25 (longer than the 15s lease)
docker compose exec api node dist/cli/demo.js burst       # 500 events at once; tracks API latency until every event is terminal
docker compose exec api node dist/cli/demo.js all         # everything except crash
docker compose exec api node dist/cli/demo.js show <eventId>
```

**Worker crash, step by step:** run the `crash` scenario. It prints which worker holds the event, e.g. `docker kill surpluss-worker-1`. Run that command in a second terminal. About 15s later (the lease timeout) the other worker reclaims the event. The history then shows attempt #1 `ABANDONED` (lease expired) and attempt #2 `SUCCEEDED` on the other worker, with exactly one `processed_orders` row. Bring the killed worker back with `docker compose up -d worker-1`.

To inspect the business table directly:

```bash
docker compose exec postgres psql -U webhook_user -d webhook_db \
  -c "select event_id, count(*) from processed_orders group by 1 having count(*) > 1"   # always empty
```

## Architecture

```
            POST /webhooks                       claim (FOR UPDATE SKIP LOCKED)
 sender ──────────────────► API ──INSERT──► webhook_events ◄────────────────── worker-1 (4 slots)
            202 Accepted         ON CONFLICT          ▲     heartbeat / complete   worker-2 (4 slots)
                                 DO NOTHING*          │
                                                      │  one transaction:
 ops page (Next.js) ──GET/POST──► API ──SELECT──►     ├─ webhook_events.status = PROCESSED
                                                      ├─ INSERT processed_orders
                                                      └─ processing_attempts.result = SUCCEEDED
```
\* `DO UPDATE` only to increment `duplicate_deliveries`. The first payload is never overwritten.

**Tables**

- `webhook_events`: one row per `eventId` (primary key). Holds the queue state: `status`, `attempt_count` (total attempts ever, and the number of the latest attempt), `cycle_attempts` (attempts in the current retry budget), `available_at` (next eligible time), `locked_by` and `lease_expires_at` (current owner and lease), `last_error`. A CHECK constraint enforces that a row is `PROCESSING` exactly when it has an owner and a lease.
- `processed_orders(event_id PK, order_id, processed_at)`: the business action. `event_id` is the primary key, so the database itself refuses a second row for an event.
- `processing_attempts`: one row per attempt with event, attempt number (unique per event), worker id, start and finish time, result (`RUNNING`/`SUCCEEDED`/`FAILED`/`ABANDONED`) and error.

**Event lifecycle**

```
RECEIVED ──claim──► PROCESSING ──success──────────────► PROCESSED
                      │   ▲  │
          failure,    │   │  └─ failure, budget used up
          budget left ▼   │     or non-retryable error ──► FAILED ──manual retry──► RETRY_WAIT
                   RETRY_WAIT (available_at = now + backoff)            (fresh budget)
                      
PROCESSING with an expired lease ──claim by another worker──► PROCESSING (or FAILED if no budget left)
```

**How workers coordinate.** No worker talks to another; Postgres is the only coordination point.

1. **Claim.** In one transaction a worker selects the oldest ready event (`RECEIVED`/`RETRY_WAIT` with `available_at <= now()`, or `PROCESSING` with an expired lease) using `FOR UPDATE SKIP LOCKED`. It sets `status = PROCESSING`, `locked_by = <worker id>` and `lease_expires_at = now() + 15s`, increments `attempt_count`/`cycle_attempts`, and inserts a `RUNNING` attempt row. `SKIP LOCKED` means concurrent claimers never get the same row and never wait on each other.
2. **Heartbeat.** Every 5s the worker extends its lease. If the heartbeat finds it no longer owns the event, it aborts the attempt.
3. **Complete or fail.** Completion is a single transaction: mark the event `PROCESSED`, insert into `processed_orders`, mark the attempt `SUCCEEDED`. Failure is also a single transaction: mark the attempt `FAILED` and either schedule a retry (`RETRY_WAIT`, `available_at = now() + backoff`) or give up (`FAILED`).
4. **Fencing.** Every write after the claim is conditional on `status = 'PROCESSING' AND locked_by = me AND attempt_count = my attempt number`. A worker that lost its lease (killed, paused, partitioned) and comes back later matches zero rows, so its late result is discarded.
5. **Recovery.** There is no separate reaper. An event whose lease expired is claimable like any ready event. The claimer marks the dead worker's attempt `ABANDONED` and starts a new attempt.

Each worker container runs `WORKER_CONCURRENCY` (default 4) independent claim loops. Each loop has its own worker id (`worker-1/3f9a/s2` = container / random per-process instance / slot), which is what you see in `locked_by` and in the attempt history.

## Libraries

| Library | Why |
|---|---|
| **NestJS** (required) | API and workers share modules. A worker is a Nest application context with no HTTP server. |
| **Next.js** (required) | Single ops page, server-rendered. It calls the API server-side, and manual retry is a server action, so the browser never calls the API and no CORS setup is needed. |
| **Kysely + pg** | Type-safe SQL query builder. The queue's correctness lives in precise SQL (`FOR UPDATE SKIP LOCKED`, `ON CONFLICT`, conditional fenced `UPDATE`s, transactions) that I want to read and control directly. Kysely keeps that SQL visible while type-checking columns. Its built-in migrator runs from the compiled bundle, and it needs no native or downloaded engine binaries. |
| **class-validator** | Request validation for `POST /webhooks` via Nest's `ValidationPipe`. |
| **Vitest + supertest** | Tests run against a **real Postgres**. Locking behaviour can't be meaningfully tested with mocks. |

**PostgreSQL-backed queue rather than Redis/BullMQ.** The key requirement is that the business row and the "this event is done" state can never disagree. With the queue in the same database as `processed_orders`, both change in one transaction, so a crash can't leave them half-applied. With a separate broker that becomes a dual-write problem (the DB commits but the job ack is lost, or the reverse), solvable only with extra machinery. Postgres with `SKIP LOCKED` comfortably handles this volume, and it means one fewer service to run and reason about.

## Correctness guarantees

- **Persisted before acknowledged.** `POST /webhooks` awaits the INSERT before returning 202. If the insert fails the sender gets a 5xx and can redeliver.
- **One event row per `eventId`, even for simultaneous deliveries.** The primary key plus `INSERT … ON CONFLICT` is atomic, so there is no check-then-insert race. The first payload wins, and later ones only increment `duplicate_deliveries`. (Test: 40 parallel HTTP requests → 1 row, 39 duplicates.)
- **At most one `processed_orders` row per event.** There are two independent layers. (1) The completion transaction is fenced, so only the current lease holder can commit it, and that happens at most once because it moves the event out of `PROCESSING`. (2) `processed_orders.event_id` is a primary key, so even a bug in layer 1 cannot produce a second row.
- **No partial completion.** The business insert and `status = PROCESSED` commit together. The brief's case of a crash after the business action but before marking the event complete cannot leave a row behind: Postgres rolls back the uncommitted transaction, and the recovering worker writes the single row. (A test kills the database connection mid-transaction to prove this.)
- **Two workers never process the same event at the same time,** provided heartbeats keep working (see limitations). Claims are serialised by row locks with `SKIP LOCKED`. A second claim is only possible after the lease expires, and fencing then neutralises the old owner. (Test: 20 concurrent claimers on one event → 1 claim; 10 workers draining 200 events → exactly 200 attempts.)
- **Retries are bounded.** Every attempt, including ones abandoned by a crash, counts against `MAX_ATTEMPTS`, so even an event that crashes its worker every time ends in `FAILED`. Backoff is `min(1s · 2^(n−1), 30s)` with 50–100% jitter.
- **Nothing stays in `PROCESSING` forever.** Every `PROCESSING` row has a lease, enforced by a CHECK constraint. Once it expires, any live worker reclaims it.
- **The simulate contract** holds for awkward values. `fail_then_succeed:N` compares against the global attempt number, so with N above the cap the event fails, and manual retries continue at the next attempt number until N is passed. `slow:N` longer than the lease succeeds in one attempt because heartbeats keep the lease alive. Sleeps longer than about 24.8 days are chunked, because Node's `setTimeout` would otherwise overflow and fire immediately.
- **Time comes from the database.** Leases and backoff use Postgres `now()`, never container clocks, so clock skew between containers doesn't matter.

## Known limitations

- **A stalled-but-alive worker can cause double execution of the work, but not a double write.** If a worker can't heartbeat for longer than `WORKER_LEASE_MS` (15s) while still running (a blocked event loop, a long GC pause, a network partition from Postgres), another worker reclaims the event and runs it too. Fencing and the primary key guarantee only one of them commits and only one `processed_orders` row exists. But the *work itself* ran twice. That's harmless here because the action is a DB insert. For a real external side effect (charging a card, calling a partner API) it would happen twice unless the downstream accepts an idempotency key (see What I'd do next).
- **Recovery is not instant.** A killed worker's event is picked up only after its lease expires, so up to 15s plus one poll interval (0.5s). A shorter lease means faster recovery but more heartbeat traffic and more false takeovers during brief stalls.
- **Crashes spend retry budget.** An event that is mid-flight in five consecutive `docker kill`s ends `FAILED` even though the event itself is fine. Graceful `docker stop` does *not* spend budget: workers stop claiming, give in-flight attempts 8s, then release them back to `RETRY_WAIT` with the attempt refunded.
- **Very slow events can starve the queue.** `slow:N` holds a slot for the full N seconds, and there is no maximum processing time. With 2 workers × 4 slots, eight `slow:3600` events would block all other processing for an hour.
- **Polling.** Each idle slot polls every 500ms (16 cheap indexed queries per second for this deployment). New events wait up to 0.5s before pickup. Fine at this scale, wasteful at large scale.
- **One event per claim transaction.** Throughput is bounded by database round-trips per event. The 500-event burst drains in about 20s, and most of that is the deliberately failing and backoff events.
- **No per-order ordering.** Two events for the same `orderId` may be processed concurrently or out of order.
- **A redelivery with a different payload is silently ignored** (only counted in `duplicate_deliveries`). It is not flagged or alerted on, even though it may indicate a sender bug.
- **Malformed events fail permanently without retrying.** An unknown `simulate` value (e.g. `banana`, `slow:-1`) or a missing `data.orderId` goes straight to `FAILED` after one attempt. Manual retry is still possible.
- **Unbounded growth.** `webhook_events` and `processing_attempts` are never pruned.
- **No auth** on any endpoint, including manual retry (out of scope per the brief).
- **The ops page** shows the newest 200 events (filterable by status) with no pagination, and refreshes by polling every 2s.

## Decisions (where the brief was open)

- **Queue in Postgres, not Redis** (see Libraries): it gives atomic completion and one fewer service.
- **Duplicates with a different payload:** return 202, keep the first, count the redelivery. Don't return 409, because senders treat non-2xx as "retry", which would cause pointless redelivery storms.
- **Unknown top-level request fields** are stripped, not rejected. Senders add fields over time, and rejecting a webhook for an extra field loses data.
- **"Attempt number" for `fail_then_succeed:N`** is the event's global attempt counter (`attempt_count`). It includes attempts abandoned by crashes and keeps counting across manual retries, matching "attempt numbers keep increasing; they do not reset".
- **Retry budget:** `MAX_ATTEMPTS` (default 5) attempts per cycle. A manual retry resets the budget (`cycle_attempts = 0`) but not the attempt numbers.
- **Non-retryable errors** (malformed simulate value, missing `orderId`) skip the retries, since retrying can't fix them.
- **Concurrency inside a worker container:** 4 slots per container, each a separately identified worker. The brief's "two workers never process the same event" therefore holds at slot level too. Set `WORKER_CONCURRENCY=1` for one event per container.
- **Lease 15s and heartbeat 5s:** this tolerates two missed heartbeats before takeover while keeping the crash demo quick. All values are configurable via environment variables in `docker-compose.yml`.
- **Manual retry** is `POST /events/:eventId/retry` (also a button on the ops page). It returns `409` for events that aren't `FAILED`.

## Tests

The tests run against a real Postgres (the global setup recreates a `webhook_test` database each run):

```bash
docker compose up -d postgres
cd backend
npm install
# macOS/Linux:
TEST_DATABASE_URL=postgresql://webhook_user:local_dev_password@localhost:5433/webhook_test npm test
# Windows PowerShell:
$env:TEST_DATABASE_URL="postgresql://webhook_user:local_dev_password@localhost:5433/webhook_test"; npm test
```

25 tests in 5 files:

- `test/concurrency.spec.ts`: 20 concurrent claimers on one event → exactly one claim. 10 workers draining 200 events → each processed exactly once, spread across workers. 30 duplicate deliveries racing with 6 workers → one `processed_orders` row.
- `test/crash-recovery.spec.ts`: a dead worker's event is recovered after its lease expires. **A crash after the business insert but before commit** (the database connection is killed mid-transaction) leaves no row, and recovery writes exactly one. A zombie worker's late complete/fail/heartbeat is rejected. A slow attempt that outlives its lease is taken over and the original result is discarded. Repeated crashes exhaust the budget. Graceful shutdown releases the event and refunds the attempt.
- `test/retries.spec.ts`: `fail_then_succeed:2` gives F, F, S. `always_fail` stops at the cap and is never claimed again. Backoff schedules retries in the future. Manual retry gives a fresh budget with attempt numbers continuing 1…6. Non-`FAILED` events can't be retried. Malformed events fail immediately.
- `test/ingestion.spec.ts` (HTTP): 202 after persistence, 40 simultaneous duplicate requests → 1 row, first payload wins, invalid body → 400.
- `src/events/simulate.spec.ts`: the simulate contract, including awkward values, timer overflow and backoff.

## What I'd do next

1. **Idempotent downstream calls / outbox.** This is the biggest gap if the business action stops being a local insert: pass `event_id` as an idempotency key to external services, or write an outbox row inside the completion transaction and deliver it separately. It closes the "stalled worker runs the work twice" limitation, which is the only remaining way to double-execute.
2. **Maximum processing time per attempt.** Protects capacity from pathological slow events by aborting and failing an attempt after a deadline, instead of letting it hold a slot indefinitely.
3. **Metrics and alerting:** queue depth, age of the oldest ready event, attempt outcomes per worker, `FAILED` count, duplicate-with-different-payload count. Today you can only see problems by looking at the ops page.
4. **`LISTEN/NOTIFY` wake-ups and batch claiming.** Lower pickup latency and higher throughput, and it drops idle polling. It comes after the above because the current numbers are adequate and correctness/visibility matter more.
5. **Retention:** archive or prune terminal events and attempts after N days.
6. **Detect payload mismatches on redelivery** by storing a payload hash and alerting on a mismatch.
