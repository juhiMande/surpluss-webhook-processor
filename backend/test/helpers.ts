import { sql, type Kysely } from 'kysely';

import { createDatabase } from '../src/db/database.js';
import type { Database, WebhookPayload } from '../src/db/schema.js';
import {
  EventProcessor,
  type ProcessorConfig,
} from '../src/events/event-processor.js';
import { EventsRepository } from '../src/events/events.repository.js';

export function testDatabaseUrl(): string {
  return (
    process.env.TEST_DATABASE_URL ??
    'postgresql://webhook_user:local_dev_password@localhost:5432/webhook_test'
  );
}

export function openDb(poolSize = 20): Kysely<Database> {
  return createDatabase(testDatabaseUrl(), poolSize);
}

export async function resetDb(db: Kysely<Database>) {
  await sql`TRUNCATE processing_attempts, processed_orders, webhook_events`.execute(
    db,
  );
}

export const fastConfig: ProcessorConfig = {
  maxAttempts: 3,
  retryBaseDelayMs: 0, // retries are immediately eligible, keeps tests fast
  retryMaxDelayMs: 0,
  leaseMs: 5_000,
  heartbeatMs: 1_000,
};

export function processor(
  repo: EventsRepository,
  workerId: string,
  overrides: Partial<ProcessorConfig> = {},
) {
  return new EventProcessor(repo, { ...fastConfig, ...overrides }, workerId);
}

export function event(
  eventId: string,
  data: Record<string, unknown> = {},
): WebhookPayload {
  return {
    eventId,
    type: 'order.created',
    data: { orderId: `ORD-${eventId}`, ...data },
  };
}

/** Run every processor in its own loop until none of them can claim anything. */
export async function drain(processors: EventProcessor[]) {
  await Promise.all(
    processors.map(async (p) => {
      while ((await p.runOnce()) !== 'idle') {
        /* keep going */
      }
    }),
  );
}

export async function countProcessedOrders(
  db: Kysely<Database>,
  eventId?: string,
) {
  let q = db
    .selectFrom('processed_orders')
    .select((eb) => eb.fn.countAll<number>().as('n'));
  if (eventId) q = q.where('event_id', '=', eventId);
  return Number((await q.executeTakeFirstOrThrow()).n);
}

export async function expireLease(db: Kysely<Database>, eventId: string) {
  await db
    .updateTable('webhook_events')
    .set({ lease_expires_at: sql`now() - interval '1 second'` })
    .where('event_id', '=', eventId)
    .execute();
}

export function attemptsOf(db: Kysely<Database>, eventId: string) {
  return db
    .selectFrom('processing_attempts')
    .selectAll()
    .where('event_id', '=', eventId)
    .orderBy('attempt_number')
    .execute();
}

export function eventRow(db: Kysely<Database>, eventId: string) {
  return db
    .selectFrom('webhook_events')
    .selectAll()
    .where('event_id', '=', eventId)
    .executeTakeFirstOrThrow();
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
