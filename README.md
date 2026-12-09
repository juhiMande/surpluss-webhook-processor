# Surpluss webhook processor

NestJS API that receives webhooks and saves them to Postgres, two worker containers that process them in the background, and a small Next.js page to see what's going on.

## Running it

```
docker compose up --build
```

This starts postgres, runs the migrations, then starts the api, worker-1, worker-2 and the frontend. No .env needed.

- API: http://localhost:3000
- Ops page: http://localhost:3001
- Postgres: localhost:5433 (I used 5433 so it doesn't clash with a local postgres). user `webhook_user`, password `local_dev_password`, db `webhook_db`

Example:

```
curl -X POST http://localhost:3000/webhooks -H "content-type: application/json" \
  -d '{"eventId":"evt_123","type":"order.created","data":{"orderId":"ORD-1001","customerId":"CUS-42","simulate":"fail_then_succeed:2"}}'
```

(on Windows powershell use `curl.exe`)

Endpoints:

- `POST /webhooks` - save event, returns 202
- `GET /events?status=&limit=` - latest events with their attempts
- `GET /events/:eventId` - one event, its attempts and its processed_orders row
- `POST /events/:eventId/retry` - manual retry, only for FAILED events (409 otherwise)
- `GET /stats` - counts per status, processed_orders count, what's in flight

## Demo scenarios

I wrote a small script for each scenario in the brief. It sends the events, waits until they're done, prints the attempt history and a PASS/FAIL line at the end.

```
docker compose exec api node dist/cli/demo.js duplicate
docker compose exec api node dist/cli/demo.js temporary
docker compose exec api node dist/cli/demo.js permanent
docker compose exec api node dist/cli/demo.js parallel
docker compose exec api node dist/cli/demo.js crash
docker compose exec api node dist/cli/demo.js awkward
docker compose exec api node dist/cli/demo.js burst
docker compose exec api node dist/cli/demo.js show <eventId>
```

- duplicate: sends the same eventId 25 times (20 at the same time), checks there is 1 processed_orders row
- temporary: `fail_then_succeed:2`, should fail twice then succeed
- permanent: `always_fail`, stops after 5 attempts, then waits 10s to check nothing else happens
- parallel: 8 events with `slow:5`, they finish in about 5s spread over both workers
- crash: sends a `slow:30` event and prints which worker has it, e.g. `docker kill surpluss-worker-1`. Run that in another terminal. After ~15s (lease timeout) the other worker picks it up. Start the killed one again with `docker compose up -d worker-1`
- awkward: `fail_then_succeed:50` (more than the retry limit) and `slow:25` (longer than the lease)
- burst: 500 events at once, checks the api still responds and everything ends up PROCESSED or FAILED

To check for duplicates directly in the db:

```
docker compose exec postgres psql -U webhook_user -d webhook_db -c "select event_id, count(*) from processed_orders group by 1 having count(*) > 1"
```

## Architecture

Flow:

1. `POST /webhooks` inserts into `webhook_events` and only then returns 202. `event_id` is the primary key, so I use `INSERT ... ON CONFLICT` - the first payload is kept and a duplicate just increments `duplicate_deliveries`.
2. Workers poll for the next event that is ready (`RECEIVED`/`RETRY_WAIT` and `available_at <= now()`), or one that is `PROCESSING` but whose lease has expired.
3. The worker claims it in a transaction with `SELECT ... FOR UPDATE SKIP LOCKED`, sets it to `PROCESSING`, sets `locked_by` and `lease_expires_at = now() + 15s`, and adds a row to `processing_attempts`.
4. While running it sends a heartbeat every 5s to extend the lease.
5. On success, in one transaction: event -> `PROCESSED`, insert into `processed_orders`, attempt -> `SUCCEEDED`.
6. On failure: attempt -> `FAILED`, event -> `RETRY_WAIT` with a backoff delay, or `FAILED` if it's out of attempts.

The workers don't talk to each other, all the coordination happens through postgres row locks and the lease columns.

Statuses: `RECEIVED -> PROCESSING -> PROCESSED`, or `PROCESSING -> RETRY_WAIT -> PROCESSING ...`, or `-> FAILED`. A manual retry moves `FAILED -> RETRY_WAIT`.

Tables:

- `webhook_events` - the event + queue state (status, attempt_count, cycle_attempts, available_at, locked_by, lease_expires_at, last_error). There's a check constraint so a row is PROCESSING only if it has an owner and a lease.
- `processed_orders (event_id PK, order_id, processed_at)` - the business action.
- `processing_attempts` - one row per attempt: attempt number, worker id, start/finish time, result (RUNNING / SUCCEEDED / FAILED / ABANDONED), error.

Each worker container runs 4 loops at once (`WORKER_CONCURRENCY`). Each loop has its own id like `worker-1/3f9a/s2` (container / random id per process / slot), which is what shows up in `locked_by` and the attempt history.

Crash recovery: if a worker dies it stops sending heartbeats, so the lease expires after 15s and another worker picks the event up. That worker marks the old attempt as `ABANDONED` and starts a new one. There is no separate cleanup job, an expired lease is just claimable like a ready event.

Old/zombie workers: every update after the claim has `WHERE status = 'PROCESSING' AND locked_by = me AND attempt_count = my attempt`. If a worker froze and someone else took over, `attempt_count` has changed, so the old worker's updates don't match any row and are ignored.

## Libraries

- NestJS and Next.js - required. The worker is a Nest app without the http server, so it shares the db module and config with the api. The Next page calls the api from the server side (and retry is a server action), so I didn't need CORS.
- Kysely + pg for the database. I started with Prisma but switched, because the important parts here are specific SQL (`SKIP LOCKED`, `ON CONFLICT`, conditional updates inside transactions) and with Kysely I can write that SQL directly and still get types. It also doesn't need any engine binaries, which made the docker build simpler.
- class-validator for the request body.
- Vitest + supertest for tests. The tests use a real postgres because the locking can't really be tested with mocks.

Why postgres as the queue instead of Redis/BullMQ: the main requirement is that processed_orders and the event status never disagree. If both are in postgres I can update them in the same transaction. With a separate queue I'd have to deal with the db write succeeding and the job ack failing (or the other way round). It's also one less service to run.

## Correctness guarantees

- Events are saved before the 202 is sent. If the insert fails the sender gets a 500 and can retry.
- One row per eventId even with simultaneous requests, because of the primary key + `ON CONFLICT` (no read-then-insert race). Tested with 40 parallel requests.
- At most one processed_orders row per event. Only the worker that currently owns the event can commit the completion, and it can only happen once because it moves the event out of PROCESSING. And even if that logic had a bug, `processed_orders.event_id` is a primary key.
- Crash after the business action but before marking complete can't leave a half state, because both happen in one transaction. If the worker dies before commit postgres rolls it back. I have a test that kills the db connection in the middle of that transaction.
- Two workers don't get the same event: `SKIP LOCKED` + the lease. Someone else can only take it after the lease expires, and then the fencing above stops the old worker from writing.
- Retries are limited to `MAX_ATTEMPTS` (5). Crashed attempts count too, so an event that keeps crashing the worker still ends as FAILED. Backoff is 1s, 2s, 4s... up to 30s, with some random jitter.
- Nothing stays in PROCESSING forever, since every PROCESSING row has a lease that expires.
- simulate values: `fail_then_succeed:N` uses the global attempt number, so if N is bigger than the limit it fails, and after a manual retry it continues from the next attempt number. `slow:N` longer than the lease works because of the heartbeat. Very long sleeps are split up because setTimeout breaks above ~24.8 days.
- Lease and backoff times use postgres `now()`, not the container clock.

## Known limitations

- If a worker is alive but can't heartbeat for more than 15s (frozen event loop, long GC pause, lost connection to the db), another worker takes the event and runs it again. Only one of them can commit so the db is still correct, but the work itself ran twice. Here it's just an insert so it doesn't matter, but for a real external call (e.g. payment) it would need an idempotency key.
- Recovery isn't instant. A killed worker's event waits until the lease expires, so up to ~15s.
- Crashes use up retry attempts. If an event is in flight during 5 `docker kill`s in a row it ends FAILED even though nothing was wrong with it. A normal `docker stop` doesn't count: the worker waits 8s for running events and then gives them back without counting the attempt.
- There's no max processing time. `slow:3600` keeps a slot busy for an hour. With 2 workers x 4 slots, 8 of those would block everything else.
- Workers poll every 500ms when idle, so a new event can wait up to half a second. Fine for this, but LISTEN/NOTIFY would be better at scale.
- One event is claimed per transaction, so throughput is limited by db round trips.
- No ordering per orderId. Two events for the same order can run at the same time.
- A duplicate with a different payload is just ignored (counted in duplicate_deliveries). Nothing alerts on it.
- An unknown simulate value or a missing orderId goes straight to FAILED without retrying. You can still retry it manually.
- Tables grow forever, there's no cleanup.
- No auth, including the retry endpoint.
- The ops page only shows the latest 200 events and refreshes every 2s.

## Decisions

- Duplicate with a different payload -> still 202, keep the first one. A 409 would make most senders keep retrying.
- Extra fields in the request body are stripped instead of rejected, so the webhook isn't lost if the sender adds a field.
- "Attempt number" for fail_then_succeed is the total attempt count of the event, including crashed attempts and attempts before a manual retry.
- Manual retry resets the budget (cycle_attempts = 0) but attempt numbers keep increasing.
- Errors that retrying can't fix (bad simulate value, missing orderId) fail immediately.
- 4 slots per worker container. Set `WORKER_CONCURRENCY=1` if you want one event at a time per container.
- Lease 15s, heartbeat 5s, so a worker can miss 2 heartbeats before someone takes over. All of these are env vars in docker-compose.yml.

## Tests

Tests need postgres running (they create a `webhook_test` db):

```
docker compose up -d postgres
cd backend
npm install
TEST_DATABASE_URL=postgresql://webhook_user:local_dev_password@localhost:5433/webhook_test npm test
```

On powershell: `$env:TEST_DATABASE_URL="postgresql://webhook_user:local_dev_password@localhost:5433/webhook_test"; npm test`

- `concurrency.spec.ts` - 20 workers trying to claim the same event (only 1 gets it), 10 workers processing 200 events (each processed once), duplicates arriving while workers are running (1 row)
- `crash-recovery.spec.ts` - dead worker's event gets recovered, connection killed after the processed_orders insert but before commit (0 rows, then 1 after recovery), old worker tries to write after losing the lease (ignored), attempt longer than the lease, repeated crashes end in FAILED, shutdown releases the event
- `retries.spec.ts` - fail/fail/success, always_fail stops at the limit, backoff, manual retry continues attempt numbers, bad events fail straight away
- `ingestion.spec.ts` - 202 + saved, 40 simultaneous duplicates, first payload kept, bad body is 400
- `simulate.spec.ts` - parsing simulate values, timer overflow, backoff

## What I'd do next

1. Idempotency keys / outbox for external calls. That's the only case left where work can run twice (the frozen worker case), and it matters as soon as processing calls a real external service.
2. A max time per attempt, so slow events can't block workers forever.
3. Metrics and alerts: queue size, age of oldest waiting event, FAILED count. Right now you only see problems on the ops page.
4. LISTEN/NOTIFY instead of polling, and claiming events in batches. Lower priority because the current numbers are ok.
5. Cleanup of old events and attempts.
6. Store a payload hash and alert when a duplicate comes with a different payload.
