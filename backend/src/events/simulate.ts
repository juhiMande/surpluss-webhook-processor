// data.simulate values: ok (default), fail_then_succeed:N, always_fail, slow:N
// anything else = bad event, no point retrying -> goes straight to FAILED
export type Simulation =
  | { kind: 'ok' }
  | { kind: 'fail_then_succeed'; failures: number }
  | { kind: 'always_fail' }
  | { kind: 'slow'; seconds: number }
  | { kind: 'invalid'; reason: string };

export class ProcessingError extends Error {
  constructor(
    message: string,
    readonly retryable: boolean,
  ) {
    super(message);
    this.name = 'ProcessingError';
  }
}

export class AbortedError extends Error {
  constructor(readonly reason: unknown) {
    super(`Processing aborted: ${String(reason)}`);
    this.name = 'AbortedError';
  }
}

export function parseSimulation(value: unknown): Simulation {
  if (value === undefined || value === null) return { kind: 'ok' };
  if (typeof value !== 'string') {
    return {
      kind: 'invalid',
      reason: `simulate must be a string, got ${typeof value}`,
    };
  }
  const v = value.trim();
  if (v === '' || v === 'ok') return { kind: 'ok' };
  if (v === 'always_fail') return { kind: 'always_fail' };

  let m = /^fail_then_succeed:(\d+)$/.exec(v);
  if (m) {
    // huge N -> Infinity, which just means it keeps failing (fine)
    return { kind: 'fail_then_succeed', failures: Number(m[1]) };
  }

  m = /^slow:(\d+(?:\.\d+)?)$/.exec(v);
  if (m) return { kind: 'slow', seconds: Number(m[1]) };

  return {
    kind: 'invalid',
    reason: `Unsupported simulate value: ${JSON.stringify(value)}`,
  };
}

export async function runSimulation(
  sim: Simulation,
  attemptNumber: number,
  signal: AbortSignal,
): Promise<void> {
  switch (sim.kind) {
    case 'ok':
      return;
    case 'always_fail':
      throw new ProcessingError('Simulated failure (always_fail)', true);
    case 'fail_then_succeed':
      if (attemptNumber <= sim.failures) {
        throw new ProcessingError(
          `Simulated failure on attempt ${attemptNumber} (fail_then_succeed:${sim.failures})`,
          true,
        );
      }
      return;
    case 'slow':
      await abortableSleep(sim.seconds * 1000, signal);
      return;
    case 'invalid':
      throw new ProcessingError(sim.reason, false);
  }
}

// setTimeout max is 2^31-1 ms (~24.8 days), above that it fires immediately.
// so sleep in chunks.
const MAX_TIMER_MS = 2 ** 31 - 1;

export function abortableSleep(
  ms: number,
  signal?: AbortSignal,
): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(new AbortedError(signal.reason));
    let remaining = ms;
    let timer: NodeJS.Timeout;
    const onAbort = () => {
      clearTimeout(timer);
      reject(new AbortedError(signal?.reason));
    };
    const tick = () => {
      if (remaining <= 0) {
        signal?.removeEventListener('abort', onAbort);
        return resolve();
      }
      const step = Math.min(remaining, MAX_TIMER_MS);
      remaining -= step;
      timer = setTimeout(tick, step);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    tick();
  });
}
