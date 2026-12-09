import { sql, type Kysely } from 'kysely';

import type {
  AttemptResult,
  Database,
  EventStatus,
  WebhookPayload,
} from '../db/schema.js';

// Every update after claiming checks: still PROCESSING + same worker + same attempt no.
// If another worker took over, attempt_count changed, so the old worker's updates hit 0 rows.
export interface Fence {
  eventId: string;
  workerId: string;
  attemptNumber: number;
}

export interface ClaimedEvent extends Fence {
  type: string;
  payload: WebhookPayload;
  cycleAttempts: number;
  // set if we took this over from a dead worker
  recoveredFrom: string | null;
}

export type ClaimResult =
  | { kind: 'claimed'; event: ClaimedEvent }
  | { kind: 'exhausted'; eventId: string } // recovered an expired lease, but no budget left
  | { kind: 'none' };

export interface FailureInput {
  error: string;
  retryable: boolean;
  maxAttempts: number;
  cycleAttempts: number;
  delayMs: number;
}

export type FailureOutcome = 'RETRY_WAIT' | 'FAILED' | 'LOST';

export class EventsRepository {
  constructor(private readonly db: Kysely<Database>) {}

  // first payload wins, duplicates only increase the counter.
  // event_id is the PK so concurrent inserts can't both succeed.
  async ingest(payload: WebhookPayload): Promise<{ duplicate: boolean }> {
    const row = await sql<{ inserted: boolean }>`
      INSERT INTO webhook_events (event_id, type, payload)
      VALUES (${payload.eventId}, ${payload.type}, ${JSON.stringify(payload)}::jsonb)
      ON CONFLICT (event_id) DO UPDATE
        SET duplicate_deliveries = webhook_events.duplicate_deliveries + 1
      RETURNING (xmax = 0) AS inserted
    `.execute(this.db);
    return { duplicate: !row.rows[0].inserted };
  }

  // Claim next ready event, or one with an expired lease.
  // SKIP LOCKED: if another worker has the row locked we just skip it.
  async claimNext(
    workerId: string,
    leaseMs: number,
    maxAttempts: number,
  ): Promise<ClaimResult> {
    return this.db.transaction().execute(async (trx) => {
      const candidate = await sql<{
        event_id: string;
        status: EventStatus;
        cycle_attempts: number;
        attempt_count: number;
        locked_by: string | null;
      }>`
        SELECT event_id, status, cycle_attempts, attempt_count, locked_by
        FROM webhook_events
        WHERE (status IN ('RECEIVED', 'RETRY_WAIT') AND available_at <= now())
           OR (status = 'PROCESSING' AND lease_expires_at <= now())
        ORDER BY available_at, received_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      `.execute(trx);

      const row = candidate.rows[0];
      if (!row) return { kind: 'none' } as const;

      let recoveredFrom: string | null = null;

      if (row.status === 'PROCESSING') {
        // previous worker died. it can't have written processed_orders, otherwise
        // the event would be PROCESSED already (same transaction)
        recoveredFrom = row.locked_by;
        await trx
          .updateTable('processing_attempts')
          .set({
            result: 'ABANDONED',
            finished_at: sql`now()`,
            error: `Lease expired: ${row.locked_by} stopped heartbeating`,
          })
          .where('event_id', '=', row.event_id)
          .where('attempt_number', '=', row.attempt_count)
          .where('result', '=', 'RUNNING')
          .execute();

        // crashed attempts count too, otherwise an event that always crashes
        // the worker would loop forever
        if (row.cycle_attempts >= maxAttempts) {
          await trx
            .updateTable('webhook_events')
            .set({
              status: 'FAILED',
              locked_by: null,
              lease_expires_at: null,
              last_error: `Lease expired on attempt ${row.attempt_count} and the retry budget (${maxAttempts}) is exhausted`,
              completed_at: sql`now()`,
              updated_at: sql`now()`,
            })
            .where('event_id', '=', row.event_id)
            .execute();
          return { kind: 'exhausted', eventId: row.event_id } as const;
        }
      }

      const claimed = await trx
        .updateTable('webhook_events')
        .set({
          status: 'PROCESSING',
          locked_by: workerId,
          lease_expires_at: sql`now() + ${leaseMs} * interval '1 millisecond'`,
          attempt_count: sql`attempt_count + 1`,
          cycle_attempts: sql`cycle_attempts + 1`,
          updated_at: sql`now()`,
        })
        .where('event_id', '=', row.event_id)
        .returning([
          'event_id',
          'type',
          'payload',
          'attempt_count',
          'cycle_attempts',
        ])
        .executeTakeFirstOrThrow();

      await trx
        .insertInto('processing_attempts')
        .values({
          event_id: claimed.event_id,
          attempt_number: claimed.attempt_count,
          worker_id: workerId,
        })
        .execute();

      return {
        kind: 'claimed',
        event: {
          eventId: claimed.event_id,
          workerId,
          attemptNumber: claimed.attempt_count,
          type: claimed.type,
          payload: claimed.payload,
          cycleAttempts: claimed.cycle_attempts,
          recoveredFrom,
        },
      } as const;
    });
  }

  // false = we lost the event
  async heartbeat(fence: Fence, leaseMs: number): Promise<boolean> {
    const res = await this.fenced(
      this.db.updateTable('webhook_events').set({
        lease_expires_at: sql`now() + ${leaseMs} * interval '1 millisecond'`,
      }),
      fence,
    ).executeTakeFirst();
    return res.numUpdatedRows === 1n;
  }

  // Insert processed_orders + mark PROCESSED in the same transaction, so a crash
  // can't leave one without the other. PK on processed_orders.event_id as backup.
  async complete(fence: Fence, orderId: string): Promise<'PROCESSED' | 'LOST'> {
    return this.db.transaction().execute(async (trx) => {
      // check we still own it (also locks the row)
      const owned = await this.fenced(
        trx.updateTable('webhook_events').set({
          status: 'PROCESSED',
          locked_by: null,
          lease_expires_at: null,
          last_error: null,
          completed_at: sql`now()`,
          updated_at: sql`now()`,
        }),
        fence,
      ).executeTakeFirst();
      if (owned.numUpdatedRows !== 1n) return 'LOST';

      await trx
        .insertInto('processed_orders')
        .values({ event_id: fence.eventId, order_id: orderId })
        .onConflict((oc) => oc.column('event_id').doNothing())
        .execute();

      await this.finishAttempt(trx, fence, 'SUCCEEDED', null);
      return 'PROCESSED';
    });
  }

  async fail(fence: Fence, input: FailureInput): Promise<FailureOutcome> {
    const giveUp = !input.retryable || input.cycleAttempts >= input.maxAttempts;
    return this.db.transaction().execute(async (trx) => {
      const owned = await this.fenced(
        trx.updateTable('webhook_events').set({
          status: giveUp ? 'FAILED' : 'RETRY_WAIT',
          available_at: sql`now() + ${giveUp ? 0 : input.delayMs} * interval '1 millisecond'`,
          locked_by: null,
          lease_expires_at: null,
          last_error: input.error,
          completed_at: giveUp ? sql`now()` : null,
          updated_at: sql`now()`,
        }),
        fence,
      ).executeTakeFirst();
      if (owned.numUpdatedRows !== 1n) return 'LOST';

      await this.finishAttempt(trx, fence, 'FAILED', input.error);
      return giveUp ? 'FAILED' : 'RETRY_WAIT';
    });
  }

  // used on shutdown: give the event back, and don't count the attempt
  // since the event itself didn't fail
  async release(fence: Fence, reason: string): Promise<boolean> {
    return this.db.transaction().execute(async (trx) => {
      const owned = await this.fenced(
        trx.updateTable('webhook_events').set({
          status: 'RETRY_WAIT',
          available_at: sql`now()`,
          cycle_attempts: sql`greatest(cycle_attempts - 1, 0)`,
          locked_by: null,
          lease_expires_at: null,
          last_error: reason,
          updated_at: sql`now()`,
        }),
        fence,
      ).executeTakeFirst();
      if (owned.numUpdatedRows !== 1n) return false;
      await this.finishAttempt(trx, fence, 'ABANDONED', reason);
      return true;
    });
  }

  // fresh budget, attempt numbers keep going up
  async manualRetry(
    eventId: string,
  ): Promise<'QUEUED' | 'NOT_FOUND' | 'NOT_FAILED'> {
    const res = await this.db
      .updateTable('webhook_events')
      .set({
        status: 'RETRY_WAIT',
        cycle_attempts: 0,
        available_at: sql`now()`,
        manual_retries: sql`manual_retries + 1`,
        completed_at: null,
        updated_at: sql`now()`,
      })
      .where('event_id', '=', eventId)
      .where('status', '=', 'FAILED')
      .executeTakeFirst();
    if (res.numUpdatedRows === 1n) return 'QUEUED';

    const exists = await this.db
      .selectFrom('webhook_events')
      .select('event_id')
      .where('event_id', '=', eventId)
      .executeTakeFirst();
    return exists ? 'NOT_FAILED' : 'NOT_FOUND';
  }

  // --- reads (ops page) ---

  async listEvents(opts: {
    status?: EventStatus;
    limit: number;
    offset?: number;
  }) {
    let q = this.db
      .selectFrom('webhook_events as e')
      .leftJoin('processed_orders as p', 'p.event_id', 'e.event_id')
      .selectAll('e')
      .select('p.processed_at')
      .orderBy('e.received_at', 'desc')
      .orderBy('e.event_id')
      .limit(opts.limit)
      .offset(opts.offset ?? 0);
    if (opts.status) q = q.where('e.status', '=', opts.status);
    const events = await q.execute();

    const ids = events.map((e) => e.event_id);
    const attempts = ids.length
      ? await this.db
          .selectFrom('processing_attempts')
          .selectAll()
          .where('event_id', 'in', ids)
          .orderBy('event_id')
          .orderBy('attempt_number')
          .execute()
      : [];

    return events.map((e) => ({
      ...e,
      attempts: attempts.filter((a) => a.event_id === e.event_id),
    }));
  }

  async getEvent(eventId: string) {
    const event = await this.db
      .selectFrom('webhook_events')
      .selectAll()
      .where('event_id', '=', eventId)
      .executeTakeFirst();
    if (!event) return null;
    const [attempts, processedOrders] = await Promise.all([
      this.db
        .selectFrom('processing_attempts')
        .selectAll()
        .where('event_id', '=', eventId)
        .orderBy('attempt_number')
        .execute(),
      this.db
        .selectFrom('processed_orders')
        .selectAll()
        .where('event_id', '=', eventId)
        .execute(),
    ]);
    return { ...event, attempts, processedOrders };
  }

  async stats() {
    const byStatus = await this.db
      .selectFrom('webhook_events')
      .select(['status', (eb) => eb.fn.countAll<number>().as('count')])
      .groupBy('status')
      .execute();
    const processedOrders = await this.db
      .selectFrom('processed_orders')
      .select((eb) => eb.fn.countAll<number>().as('count'))
      .executeTakeFirstOrThrow();
    const inFlight = await this.db
      .selectFrom('webhook_events')
      .select(['event_id', 'locked_by', 'lease_expires_at', 'attempt_count'])
      .where('status', '=', 'PROCESSING')
      .orderBy('event_id')
      .execute();

    const counts: Record<EventStatus, number> = {
      RECEIVED: 0,
      PROCESSING: 0,
      RETRY_WAIT: 0,
      PROCESSED: 0,
      FAILED: 0,
    };
    for (const r of byStatus) counts[r.status] = Number(r.count);
    const total = Object.values(counts).reduce((a, b) => a + b, 0);

    return {
      total,
      byStatus: counts,
      processedOrders: Number(processedOrders.count),
      inFlight,
    };
  }

  // --- helpers ---

  private fenced<QB extends { where: (...args: any[]) => any }>(
    qb: QB,
    fence: Fence,
  ): QB {
    return qb
      .where('event_id', '=', fence.eventId)
      .where('status', '=', 'PROCESSING')
      .where('locked_by', '=', fence.workerId)
      .where('attempt_count', '=', fence.attemptNumber);
  }

  private async finishAttempt(
    trx: Kysely<Database>,
    fence: Fence,
    result: AttemptResult,
    error: string | null,
  ) {
    await trx
      .updateTable('processing_attempts')
      .set({ result, error, finished_at: sql`now()` })
      .where('event_id', '=', fence.eventId)
      .where('attempt_number', '=', fence.attemptNumber)
      .where('worker_id', '=', fence.workerId)
      .execute();
  }
}
