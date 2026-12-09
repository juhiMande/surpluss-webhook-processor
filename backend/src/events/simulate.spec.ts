import { backoffDelay } from './event-processor.js';
import {
  abortableSleep,
  AbortedError,
  parseSimulation,
  runSimulation,
} from './simulate.js';

const never = new AbortController().signal;

describe('simulate contract', () => {
  it('parses every supported value, defaulting to ok', () => {
    expect(parseSimulation(undefined)).toEqual({ kind: 'ok' });
    expect(parseSimulation('ok')).toEqual({ kind: 'ok' });
    expect(parseSimulation('always_fail')).toEqual({ kind: 'always_fail' });
    expect(parseSimulation('fail_then_succeed:2')).toEqual({
      kind: 'fail_then_succeed',
      failures: 2,
    });
    expect(parseSimulation('slow:1.5')).toEqual({ kind: 'slow', seconds: 1.5 });
  });

  it('rejects malformed values as non-retryable', async () => {
    for (const v of [
      'banana',
      'slow:-1',
      'fail_then_succeed:',
      'slow:abc',
      42,
    ]) {
      const sim = parseSimulation(v);
      expect(sim.kind).toBe('invalid');
      await expect(runSimulation(sim, 1, never)).rejects.toMatchObject({
        retryable: false,
      });
    }
  });

  it('fail_then_succeed:N fails exactly attempts 1..N, by attempt number', async () => {
    const sim = parseSimulation('fail_then_succeed:2');
    await expect(runSimulation(sim, 1, never)).rejects.toMatchObject({
      retryable: true,
    });
    await expect(runSimulation(sim, 2, never)).rejects.toMatchObject({
      retryable: true,
    });
    await expect(runSimulation(sim, 3, never)).resolves.toBeUndefined();
  });

  it('handles awkward values: huge failure counts keep failing', async () => {
    const sim = parseSimulation('fail_then_succeed:99999999999999999999999');
    await expect(runSimulation(sim, 1_000_000, never)).rejects.toMatchObject({
      retryable: true,
    });
  });

  it('slow sleeps are abortable (lease loss / shutdown) and do not overflow timers', async () => {
    const ctrl = new AbortController();
    // 30 days is over the setTimeout limit, should NOT resolve straight away
    const p = abortableSleep(30 * 24 * 3600 * 1000, ctrl.signal);
    let settled = false;
    p.catch(() => undefined).finally(() => (settled = true));
    await new Promise((r) => setTimeout(r, 20));
    expect(settled).toBe(false);
    ctrl.abort('lease-lost');
    await expect(p).rejects.toBeInstanceOf(AbortedError);
  });

  it('backoff grows exponentially, is capped, and is jittered', () => {
    expect(backoffDelay(1, 1000, 30_000, () => 1)).toBe(1000);
    expect(backoffDelay(3, 1000, 30_000, () => 1)).toBe(4000);
    expect(backoffDelay(20, 1000, 30_000, () => 1)).toBe(30_000);
    expect(backoffDelay(3, 1000, 30_000, () => 0)).toBe(2000);
  });
});
