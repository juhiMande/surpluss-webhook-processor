import type { Kysely } from 'kysely';

import type { Database } from '../src/db/schema.js';
import { EventsRepository } from '../src/events/events.repository.js';
import {
  attemptsOf,
  countProcessedOrders,
  drain,
  event,
  eventRow,
  openDb,
  processor,
  resetDb,
} from './helpers.js';

describe('retries', () => {
  let db: Kysely<Database>;
  let repo: EventsRepository;

  beforeAll(() => {
    db = openDb();
    repo = new EventsRepository(db);
  });
  afterAll(() => db.destroy());
  beforeEach(() => resetDb(db));

  it('fail_then_succeed:2 fails twice, then succeeds on attempt 3', async () => {
    await repo.ingest(event('evt_t', { simulate: 'fail_then_succeed:2' }));
    await drain([processor(repo, 'w1'), processor(repo, 'w2')]);

    const attempts = await attemptsOf(db, 'evt_t');
    expect(attempts.map((a) => [a.attempt_number, a.result])).toEqual([
      [1, 'FAILED'],
      [2, 'FAILED'],
      [3, 'SUCCEEDED'],
    ]);
    expect(attempts.every((a) => a.finished_at !== null)).toBe(true);
    expect((await eventRow(db, 'evt_t')).status).toBe('PROCESSED');
    expect(await countProcessedOrders(db, 'evt_t')).toBe(1);
  });

  it('always_fail stops after MAX_ATTEMPTS and is never claimed again', async () => {
    await repo.ingest(event('evt_f', { simulate: 'always_fail' }));
    const w = processor(repo, 'w1', { maxAttempts: 3 });
    await drain([w]);

    const row = await eventRow(db, 'evt_f');
    expect(row.status).toBe('FAILED');
    expect(row.attempt_count).toBe(3);
    expect(row.last_error).toMatch(/always_fail/);
    expect(await w.runOnce()).toBe('idle');
    expect(await countProcessedOrders(db, 'evt_f')).toBe(0);
  });

  it('schedules retries with backoff instead of retrying immediately', async () => {
    await repo.ingest(event('evt_b', { simulate: 'always_fail' }));
    const w = processor(repo, 'w1', {
      retryBaseDelayMs: 60_000,
      retryMaxDelayMs: 60_000,
    });

    expect(await w.runOnce()).toBe('RETRY_WAIT');
    expect(await w.runOnce()).toBe('idle'); // not yet due
    const row = await eventRow(db, 'evt_b');
    expect(row.available_at.getTime() - Date.now()).toBeGreaterThan(25_000);
  });

  it('manual retry gives a fresh budget and attempt numbers keep increasing', async () => {
    // Needs 5 failures but the budget is 3: fails permanently first.
    await repo.ingest(event('evt_m', { simulate: 'fail_then_succeed:5' }));
    const w = processor(repo, 'w1', { maxAttempts: 3 });
    await drain([w]);
    expect((await eventRow(db, 'evt_m')).status).toBe('FAILED');

    expect(await repo.manualRetry('evt_m')).toBe('QUEUED');
    await drain([w]);

    const attempts = await attemptsOf(db, 'evt_m');
    expect(attempts.map((a) => [a.attempt_number, a.result])).toEqual([
      [1, 'FAILED'],
      [2, 'FAILED'],
      [3, 'FAILED'],
      [4, 'FAILED'],
      [5, 'FAILED'],
      [6, 'SUCCEEDED'],
    ]);
    const row = await eventRow(db, 'evt_m');
    expect(row).toMatchObject({
      status: 'PROCESSED',
      manual_retries: 1,
      cycle_attempts: 3,
    });
  });

  it('manual retry is refused for events that are not FAILED', async () => {
    await repo.ingest(event('evt_ok'));
    expect(await repo.manualRetry('evt_ok')).toBe('NOT_FAILED');
    expect(await repo.manualRetry('nope')).toBe('NOT_FOUND');
  });

  it('a malformed event fails permanently on the first attempt (no pointless retries)', async () => {
    await repo.ingest(event('evt_bad', { simulate: 'explode' }));
    await drain([processor(repo, 'w1')]);
    const row = await eventRow(db, 'evt_bad');
    expect(row).toMatchObject({ status: 'FAILED', attempt_count: 1 });
  });
});
