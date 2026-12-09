import Link from 'next/link';
import type { CSSProperties } from 'react';

import { fetchEvents, fetchStats, STATUSES, type Attempt, type WebhookEvent } from './api';
import { AutoRefresh, RetryButton } from './client';

export const dynamic = 'force-dynamic';

const COLORS: Record<string, string> = {
  RECEIVED: '#6b7280',
  PROCESSING: '#2563eb',
  RETRY_WAIT: '#d97706',
  PROCESSED: '#059669',
  FAILED: '#dc2626',
  RUNNING: '#2563eb',
  SUCCEEDED: '#059669',
  ABANDONED: '#7c3aed',
};

const cell: CSSProperties = { padding: '6px 8px', borderBottom: '1px solid #eee', verticalAlign: 'top' };
const head: CSSProperties = { ...cell, textAlign: 'left', background: '#f6f6f7', fontWeight: 600 };

function Badge({ value }: { value: string }) {
  return (
    <span
      style={{
        color: '#fff',
        background: COLORS[value] ?? '#444',
        borderRadius: 4,
        padding: '1px 6px',
        fontSize: 12,
        fontWeight: 600,
      }}
    >
      {value}
    </span>
  );
}

function time(iso: string | null) {
  return iso ? new Date(iso).toLocaleTimeString(undefined, { hour12: false }) : '—';
}

function duration(a: Attempt) {
  if (!a.finished_at) return 'running';
  return `${((new Date(a.finished_at).getTime() - new Date(a.started_at).getTime()) / 1000).toFixed(2)}s`;
}

function AttemptHistory({ e }: { e: WebhookEvent }) {
  return (
    <details>
      <summary style={{ cursor: 'pointer', fontSize: 13 }}>
        history ({e.attempts.length}) · payload
      </summary>
      <table style={{ borderCollapse: 'collapse', fontSize: 12, margin: '6px 0' }}>
        <thead>
          <tr>
            {['#', 'worker', 'started', 'finished', 'took', 'result', 'error'].map((h) => (
              <th key={h} style={head}>
                {h}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {e.attempts.map((a) => (
            <tr key={a.id}>
              <td style={cell}>{a.attempt_number}</td>
              <td style={{ ...cell, fontFamily: 'monospace' }}>{a.worker_id}</td>
              <td style={cell}>{time(a.started_at)}</td>
              <td style={cell}>{time(a.finished_at)}</td>
              <td style={cell}>{duration(a)}</td>
              <td style={cell}>
                <Badge value={a.result} />
              </td>
              <td style={{ ...cell, color: '#b00020' }}>{a.error ?? ''}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <pre style={{ fontSize: 12, background: '#f6f6f7', padding: 8, margin: 0 }}>
        {JSON.stringify(e.payload, null, 2)}
      </pre>
    </details>
  );
}

export default async function Page({
  searchParams,
}: {
  searchParams: Promise<{ status?: string }>;
}) {
  const { status } = await searchParams;
  const filter = STATUSES.includes(status as never) ? status : undefined;

  let stats, events;
  try {
    [stats, events] = await Promise.all([fetchStats(), fetchEvents(filter)]);
  } catch (err) {
    return (
      <main>
        <h1>Webhook Processor</h1>
        <p style={{ color: '#b00020' }}>Cannot reach the API: {String(err)}</p>
        <AutoRefresh />
      </main>
    );
  }

  return (
    <main>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 16 }}>
        <h1 style={{ margin: '0 0 8px' }}>Webhook Processor</h1>
        <AutoRefresh />
      </div>

      <section style={{ display: 'flex', gap: 10, flexWrap: 'wrap', margin: '8px 0 12px', fontSize: 14 }}>
        <Link href="/" style={{ fontWeight: filter ? 400 : 700 }}>
          All: {stats.total}
        </Link>
        {STATUSES.map((s) => (
          <Link key={s} href={`/?status=${s}`} style={{ fontWeight: filter === s ? 700 : 400 }}>
            <Badge value={s} /> {stats.byStatus[s]}
          </Link>
        ))}
        <span>
          · <b>processed_orders</b> rows: {stats.processedOrders}
        </span>
      </section>

      {stats.inFlight.length > 0 && (
        <p style={{ fontSize: 13, margin: '0 0 12px' }}>
          <b>In flight:</b>{' '}
          {stats.inFlight.map((f) => `${f.event_id} → ${f.locked_by}`).join(' · ')}
        </p>
      )}

      <table style={{ borderCollapse: 'collapse', width: '100%', fontSize: 13 }}>
        <thead>
          <tr>
            {['event', 'type', 'status', 'attempts', 'worker / next run', 'last error', 'received', 'details', ''].map(
              (h) => (
                <th key={h} style={head}>
                  {h}
                </th>
              ),
            )}
          </tr>
        </thead>
        <tbody>
          {events.map((e) => (
            <tr key={e.event_id}>
              <td style={{ ...cell, fontFamily: 'monospace' }}>
                {e.event_id}
                {e.duplicate_deliveries > 0 && (
                  <div style={{ color: '#6b7280', fontSize: 11 }}>+{e.duplicate_deliveries} duplicate deliveries</div>
                )}
              </td>
              <td style={cell}>{e.type}</td>
              <td style={cell}>
                <Badge value={e.status} />
                {e.processed_at && <div style={{ fontSize: 11, color: '#059669' }}>order row ✓</div>}
              </td>
              <td style={cell}>
                {e.attempt_count}
                <div style={{ fontSize: 11, color: '#6b7280' }}>
                  {e.cycle_attempts} this cycle{e.manual_retries > 0 ? ` · ${e.manual_retries} manual` : ''}
                </div>
              </td>
              <td style={{ ...cell, fontFamily: 'monospace', fontSize: 12 }}>
                {e.status === 'PROCESSING'
                  ? `${e.locked_by} (lease → ${time(e.lease_expires_at)})`
                  : e.status === 'RETRY_WAIT' || e.status === 'RECEIVED'
                    ? `due ${time(e.available_at)}`
                    : ''}
              </td>
              <td style={{ ...cell, color: '#b00020', maxWidth: 320 }}>{e.last_error ?? ''}</td>
              <td style={cell}>{time(e.received_at)}</td>
              <td style={cell}>
                <AttemptHistory e={e} />
              </td>
              <td style={cell}>{e.status === 'FAILED' && <RetryButton eventId={e.event_id} />}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {events.length === 0 && <p>No events yet. POST one to /webhooks.</p>}
      <p style={{ fontSize: 12, color: '#6b7280' }}>Showing the newest {events.length} events.</p>
    </main>
  );
}
