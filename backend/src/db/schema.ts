import type { ColumnType, Generated, JSONColumnType } from 'kysely';

export type EventStatus =
  | 'RECEIVED' // persisted, never attempted
  | 'PROCESSING' // claimed by a worker that holds a lease
  | 'RETRY_WAIT' // last attempt failed; eligible again at available_at
  | 'PROCESSED' // terminal: business action committed
  | 'FAILED'; // terminal: retry budget exhausted or non-retryable error

export const TERMINAL_STATUSES: EventStatus[] = ['PROCESSED', 'FAILED'];

export type AttemptResult =
  | 'RUNNING'
  | 'SUCCEEDED'
  | 'FAILED'
  // The worker vanished (lease expired) or was shut down mid-attempt.
  | 'ABANDONED';

export interface WebhookPayload {
  eventId: string;
  type: string;
  data: Record<string, unknown>;
}

type Timestamp = ColumnType<Date, Date | string | undefined, Date | string>;
type NullableTimestamp = ColumnType<
  Date | null,
  Date | string | null | undefined,
  Date | string | null
>;

export interface WebhookEventsTable {
  event_id: string;
  type: string;
  payload: JSONColumnType<WebhookPayload>;
  status: Generated<EventStatus>;
  /** Total attempts ever started. Also the attempt number of the latest attempt. */
  attempt_count: Generated<number>;
  /** Attempts started in the current retry cycle; compared against MAX_ATTEMPTS. */
  cycle_attempts: Generated<number>;
  available_at: Generated<Date>;
  locked_by: string | null;
  lease_expires_at: NullableTimestamp;
  last_error: string | null;
  duplicate_deliveries: Generated<number>;
  manual_retries: Generated<number>;
  received_at: Generated<Date>;
  updated_at: Generated<Date>;
  completed_at: NullableTimestamp;
}

export interface ProcessedOrdersTable {
  event_id: string;
  order_id: string;
  processed_at: Generated<Date>;
}

export interface ProcessingAttemptsTable {
  id: Generated<string>;
  event_id: string;
  attempt_number: number;
  worker_id: string;
  started_at: Generated<Date>;
  finished_at: NullableTimestamp;
  result: Generated<AttemptResult>;
  error: string | null;
}

export interface Database {
  webhook_events: WebhookEventsTable;
  processed_orders: ProcessedOrdersTable;
  processing_attempts: ProcessingAttemptsTable;
}

export type { Timestamp };
