import type { Kysely } from 'kysely';

import type { Database } from '../src/db/schema.js';
import { EventsRepository } from '../src/events/events.repository.js';
import {
  attemptsOf,
  countProcessedOrders,
  drain,
  event,
  openDb,
  processor,
  resetDb,
} from './helpers.js';

describe('concurrent workers', () => {
  let db: Kysely<Database>;
  let repo: EventsRepository;

  beforeAll(() => {
    db = openDb(30);
    repo = new EventsRepository(db);
  });
  afterAll(() => db.destroy());
  beforeEach(() => resetDb(db));

  it('20 workers racing for one event: exactly one claims it', async () => {
    await repo.ingest(event('evt_race'));

    const claims = await Promise.all(
      Array.from({ length: 20 }, (_, i) => repo.claimNext(`w${i}`, 5000, 3)),
    );

    expect(claims.filter((c) => c.kind === 'claimed')).toHaveLength(1);
    expect(await attemptsOf(db, 'evt_race')).toHaveLength(1);
  });

  it('10 workers draining 200 events process each exactly once', async () => {
    for (let i = 0; i < 200; i++) await repo.ingest(event(`evt_${i}`));

    const workers = Array.from({ length: 10 }, (_, i) =>
      processor(repo, `w${i}`),
    );
    await drain(workers);

    expect(await countProcessedOrders(db)).toBe(200);
    const attempts = await db
      .selectFrom('processing_attempts')
      .selectAll()
      .execute();
    // One attempt per event: no event was ever claimed twice.
    expect(attempts).toHaveLength(200);
    expect(new Set(attempts.map((a) => a.event_id)).size).toBe(200);
    // And the work really was spread across workers.
    expect(new Set(attempts.map((a) => a.worker_id)).size).toBeGreaterThan(1);
  });

  it('duplicate deliveries arriving while workers are already processing yield one processed_orders row', async () => {
    const workers = Array.from({ length: 6 }, (_, i) =>
      processor(repo, `w${i}`),
    );

    // Deliver the same event 30 times while the workers are draining in parallel.
    const deliveries = Promise.all(
      Array.from({ length: 30 }, () =>
        repo.ingest(event('evt_dup', { simulate: 'fail_then_succeed:1' })),
      ),
    );
    const work = (async () => {
      for (let round = 0; round < 5; round++) await drain(workers);
    })();
    await Promise.all([deliveries, work]);
    await drain(workers);

    expect(await countProcessedOrders(db, 'evt_dup')).toBe(1);
    const attempts = await attemptsOf(db, 'evt_dup');
    expect(attempts.map((a) => a.result)).toEqual(['FAILED', 'SUCCEEDED']);
  });
});
