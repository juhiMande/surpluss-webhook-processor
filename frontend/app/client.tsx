'use client';

import { useRouter } from 'next/navigation';
import { useEffect, useState, useTransition } from 'react';

import { retryEvent } from './actions';

export function AutoRefresh({ intervalMs = 2000 }: { intervalMs?: number }) {
  const router = useRouter();
  const [on, setOn] = useState(true);
  useEffect(() => {
    if (!on) return;
    const t = setInterval(() => router.refresh(), intervalMs);
    return () => clearInterval(t);
  }, [on, intervalMs, router]);
  return (
    <label style={{ fontSize: 13 }}>
      <input type="checkbox" checked={on} onChange={(e) => setOn(e.target.checked)} /> auto-refresh (
      {intervalMs / 1000}s)
    </label>
  );
}

export function RetryButton({ eventId }: { eventId: string }) {
  const [pending, start] = useTransition();
  const [msg, setMsg] = useState<string | null>(null);
  return (
    <span>
      <button
        disabled={pending}
        onClick={() =>
          start(async () => {
            const r = await retryEvent(eventId);
            setMsg(r.ok ? null : r.message);
          })
        }
      >
        {pending ? 'Retrying…' : 'Retry'}
      </button>
      {msg && <span style={{ color: '#b00020', marginLeft: 6 }}>{msg}</span>}
    </span>
  );
}
