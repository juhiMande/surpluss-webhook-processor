// Server-only helpers for talking to the NestJS API. The browser never calls the
// API directly, so no CORS setup is needed; inside Docker this is http://api:3000.
export const API_URL = process.env.API_URL ?? 'http://localhost:3000';

export type EventStatus = 'RECEIVED' | 'PROCESSING' | 'RETRY_WAIT' | 'PROCESSED' | 'FAILED';
export const STATUSES: EventStatus[] = ['RECEIVED', 'PROCESSING', 'RETRY_WAIT', 'PROCESSED', 'FAILED'];

export interface Attempt {
  id: number;
  attempt_number: number;
  worker_id: string;
  started_at: string;
  finished_at: string | null;
  result: 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'ABANDONED';
  error: string | null;
}

export interface WebhookEvent {
  event_id: string;
  type: string;
  payload: { data: Record<string, unknown> };
  status: EventStatus;
  attempt_count: number;
  cycle_attempts: number;
  available_at: string;
  locked_by: string | null;
  lease_expires_at: string | null;
  last_error: string | null;
  duplicate_deliveries: number;
  manual_retries: number;
  received_at: string;
  updated_at: string;
  completed_at: string | null;
  processed_at: string | null;
  attempts: Attempt[];
}

export interface Stats {
  total: number;
  byStatus: Record<EventStatus, number>;
  processedOrders: number;
  inFlight: { event_id: string; locked_by: string; lease_expires_at: string; attempt_count: number }[];
}

async function get<T>(path: string): Promise<T> {
  const res = await fetch(`${API_URL}${path}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET ${path} -> ${res.status}`);
  return (await res.json()) as T;
}

export const fetchStats = () => get<Stats>('/stats');
export const fetchEvents = (status?: string, limit = 200) =>
  get<WebhookEvent[]>(`/events?limit=${limit}${status ? `&status=${encodeURIComponent(status)}` : ''}`);
