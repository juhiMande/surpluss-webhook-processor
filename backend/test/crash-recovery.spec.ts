import { sql, type Kysely } from 'kysely';
import pg from 'pg';

import type { Database } from '../src/db/schema.js';
import { EventsRepository } from '../src/events/events.repository.js';
import {
  attemptsOf,
  countProcessedOrders,
  event,
  eventRow,
  expireLease,
  openDb,
  processor,
  resetDb,
  sleep,
  testDatabaseUrl,
} from './helpers.js';

describe('crash recovery', () => {
  let db: Kysely<Database>;
  let repo: EventsRepository;

  beforeAll(() => {
    db = openDb();
    repo = new EventsRepository(db);
  });
  afterAll(() => db.destroy());
  beforeEach(() => resetDb(db));

  it("a dead worker's event is recovered by another worker after the lease expires", async () => {
    await repo.ingest(event('evt_c', { simulate: 'slow:60' }));

    // Worker A claims and then "dies": it never heartbeats or finishes.
    const claim = await repo.claimNext('A', 5000, 3);
    expect(claim.kind).toBe('claimed');

    // While the lease is valid nobody else can take it.
    expect(await processor(repo, 'B').runOnce()).toBe('idle');

    await expireLease(db, 'evt_c');
    // Recovery re-runs the event; make the retry quick so the test is fast.
    await db
      .updateTable('webhook_events')
      .set({ payload: sql`jsonb_set(payload, '{data,simulate}', '"ok"')` })
      .where('event_id', '=', 'evt_c')
      .execute();

    expect(await processor(repo, 'B').runOnce()).toBe('PROCESSED');

    const attempts = await attemptsOf(db, 'evt_c');
    expect(
      attempts.map((a) => [a.attempt_number, a.worker_id, a.result]),
    ).toEqual([
      [1, 'A', 'ABANDONED'],
      [2, 'B', 'SUCCEEDED'],
    ]);
    expect(await countProcessedOrders(db, 'evt_c')).toBe(1);
  });

  it('a crash after writing processed_orders but before commit leaves no row, and recovery writes exactly one', async () => {
    await repo.ingest(event('evt_k'));
    const claim = await repo.claimNext('A', 5000, 3);
    if (claim.kind !== 'claimed') throw new Error('expected claim');

    // Worker A runs its completion transaction by hand and gets as far as the
    // business insert, then the process dies (we kill its backend connection).
    const victim = new pg.Client({ connectionString: testDatabaseUrl() });
    victim.on('error', () => undefined);
    await victim.connect();
    await victim.query('BEGIN');
    await victim.query(
      `INSERT INTO processed_orders (event_id, order_id) VALUES ($1, 'ORD-evt_k')`,
      ['evt_k'],
    );
    const { rows } = await victim.query('SELECT pg_backend_pid() AS pid');
    await sql`SELECT pg_terminate_backend(${rows[0].pid})`.execute(db);
    await victim.end().catch(() => undefined);

    // Postgres rolled the transaction back: no business row, event still PROCESSING.
    expect(await countProcessedOrders(db, 'evt_k')).toBe(0);
    expect((await eventRow(db, 'evt_k')).status).toBe('PROCESSING');

    await expireLease(db, 'evt_k');
    expect(await processor(repo, 'B').runOnce()).toBe('PROCESSED');
    expect(await countProcessedOrders(db, 'evt_k')).toBe(1);
  });

  it('a zombie worker that resumes after losing its lease cannot write a second row', async () => {
    await repo.ingest(event('evt_z'));
    const claim = await repo.claimNext('A', 5000, 3);
    if (claim.kind !== 'claimed') throw new Error('expected claim');

    // A stalls (GC pause, network partition); its lease expires and B finishes the event.
    await expireLease(db, 'evt_z');
    expect(await processor(repo, 'B').runOnce()).toBe('PROCESSED');

    // A wakes up and tries to complete / fail / heartbeat its stale attempt.
    expect(await repo.complete(claim.event, 'ORD-evt_z')).toBe('LOST');
    expect(
      await repo.fail(claim.event, {
        error: 'late',
        retryable: true,
        maxAttempts: 3,
        cycleAttempts: 1,
        delayMs: 0,
      }),
    ).toBe('LOST');
    expect(await repo.heartbeat(claim.event, 5000)).toBe(false);

    expect(await countProcessedOrders(db, 'evt_z')).toBe(1);
    expect((await eventRow(db, 'evt_z')).status).toBe('PROCESSED');
  });

  it("a slow attempt that outlives its lease is reclaimed, and the original's result is discarded", async () => {
    await repo.ingest(event('evt_s', { simulate: 'slow:2' }));
    // A's heartbeat is slower than its lease: models a worker too stalled to heartbeat.
    const a = processor(repo, 'A', { leaseMs: 500, heartbeatMs: 10_000 });
    const b = processor(repo, 'B', { leaseMs: 5_000, heartbeatMs: 1_000 });

    const aRun = a.runOnce();
    await sleep(800); // A's lease has expired; A is still "working"
    const bRun = b.runOnce(); // B takes over and runs slow:2 as well

    expect(await aRun).toBe('LOST');
    expect(await bRun).toBe('PROCESSED');
    expect(await countProcessedOrders(db, 'evt_s')).toBe(1);
    const attempts = await attemptsOf(db, 'evt_s');
    expect(attempts.map((x) => [x.worker_id, x.result])).toEqual([
      ['A', 'ABANDONED'],
      ['B', 'SUCCEEDED'],
    ]);
  });

  it('repeated crashes count against the budget, so a poison event cannot loop forever', async () => {
    await repo.ingest(event('evt_p'));
    for (let i = 0; i < 3; i++) {
      const c = await repo.claimNext(`dead-${i}`, 5000, 3);
      expect(c.kind).toBe('claimed');
      await expireLease(db, 'evt_p');
    }
    expect(await processor(repo, 'B', { maxAttempts: 3 }).runOnce()).toBe(
      'exhausted',
    );

    const row = await eventRow(db, 'evt_p');
    expect(row.status).toBe('FAILED');
    expect(row.last_error).toMatch(/Lease expired/);
    expect(row.locked_by).toBeNull();
  });

  it('graceful shutdown releases the in-flight event without spending its budget', async () => {
    await repo.ingest(event('evt_g', { simulate: 'slow:30' }));
    const shutdown = new AbortController();
    const run = processor(repo, 'A').runOnce(shutdown.signal);
    await sleep(200);
    shutdown.abort('shutdown');

    expect(await run).toBe('RELEASED');
    const row = await eventRow(db, 'evt_g');
    expect(row).toMatchObject({
      status: 'RETRY_WAIT',
      cycle_attempts: 0,
      locked_by: null,
    });
    expect((await attemptsOf(db, 'evt_g'))[0].result).toBe('ABANDONED');
  });
});
