'use server';

import { revalidatePath } from 'next/cache';

import { API_URL } from './api';

export async function retryEvent(eventId: string): Promise<{ ok: boolean; message: string }> {
  const res = await fetch(`${API_URL}/events/${encodeURIComponent(eventId)}/retry`, {
    method: 'POST',
  });
  revalidatePath('/');
  if (res.ok) return { ok: true, message: `${eventId} queued for retry` };
  const body = (await res.json().catch(() => ({}))) as { message?: string };
  return { ok: false, message: body.message ?? `Retry failed (${res.status})` };
}
