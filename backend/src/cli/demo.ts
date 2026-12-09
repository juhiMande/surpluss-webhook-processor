/**
 * Reproduces the demonstration scenarios from the brief against a running stack.
 *
 *   docker compose exec api node dist/cli/demo.js <scenario>
 *
 * Scenarios: duplicate | temporary | permanent | parallel | crash | awkward | burst | all
 *            show <eventId>
 */
const API =
  process.env.DEMO_API_URL ?? `http://localhost:${process.env.PORT ?? 3000}`;
const run = Date.now().toString(36);

type Attempt = {
  attempt_number: number;
  worker_id: string;
  started_at: string;
  finished_at: string | null;
  result: string;
  error: string | null;
};
type EventDetail = {
  event_id: string;
  status: string;
  attempt_count: number;
  locked_by: string | null;
  last_error: string | null;
  duplicate_deliveries: number;
  payload: { type: string; data: Record<string, unknown> };
  attempts: Attempt[];
  processedOrders: {
    order_id: string;
    event_id: string;
    processed_at: string;
  }[];
};
type Stats = {
  total: number;
  byStatus: Record<string, number>;
  processedOrders: number;
  inFlight: { event_id: string; locked_by: string }[];
};

const TERMINAL = new Set(['PROCESSED', 'FAILED']);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (...a: unknown[]) => console.log(...a);
const title = (s: string) =>
  log(`\n=== ${s} ${'='.repeat(Math.max(0, 66 - s.length))}`);

async function send(
  eventId: string,
  data: Record<string, unknown>,
  type = 'order.created',
) {
  const res = await fetch(`${API}/webhooks`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ eventId, type, data }),
  });
  return {
    status: res.status,
    body: (await res.json()) as { duplicate?: boolean },
  };
}

async function getEvent(id: string): Promise<EventDetail> {
  const res = await fetch(`${API}/events/${encodeURIComponent(id)}`);
  if (!res.ok) throw new Error(`GET /events/${id} -> ${res.status}`);
  return (await res.json()) as EventDetail;
}

async function stats(): Promise<Stats> {
  return (await (await fetch(`${API}/stats`)).json()) as Stats;
}

async function waitTerminal(ids: string[], timeoutMs = 120_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const events = await Promise.all(ids.map(getEvent));
    if (events.every((e) => TERMINAL.has(e.status))) return events;
    if (Date.now() > deadline)
      throw new Error(`timed out waiting for ${ids.join(', ')}`);
    await sleep(500);
  }
}

function printEvent(e: EventDetail) {
  log(
    `  ${e.event_id}: ${e.status} | attempts=${e.attempt_count} | processed_orders rows=${e.processedOrders.length}` +
      (e.duplicate_deliveries
        ? ` | duplicate deliveries=${e.duplicate_deliveries}`
        : ''),
  );
  for (const a of e.attempts) {
    const took = a.finished_at
      ? `${((Date.parse(a.finished_at) - Date.parse(a.started_at)) / 1000).toFixed(1)}s`
      : 'running';
    log(
      `    #${a.attempt_number} ${a.result.padEnd(9)} ${a.worker_id.padEnd(20)} ${a.started_at.slice(11, 23)} ${took.padStart(7)}` +
        (a.error ? `  ${a.error}` : ''),
    );
  }
}

// ---------------------------------------------------------------- scenarios

async function duplicate() {
  title(
    'Duplicate event: same eventId x25 (20 simultaneous + 5 with different payloads)',
  );
  const id = `evt_dup_${run}`;
  const simultaneous = await Promise.all(
    Array.from({ length: 20 }, () =>
      send(id, { orderId: 'ORD-1001', customerId: 'CUS-42' }),
    ),
  );
  const later = [];
  for (let i = 0; i < 5; i++)
    later.push(await send(id, { orderId: `ORD-OTHER-${i}` }));
  const all = [...simultaneous, ...later];
  log(
    `  HTTP statuses: ${[...new Set(all.map((r) => r.status))].join(',')} (x${all.length})`,
  );
  log(
    `  accepted as new: ${all.filter((r) => r.body.duplicate === false).length}, as duplicate: ${all.filter((r) => r.body.duplicate).length}`,
  );
  const [e] = await waitTerminal([id]);
  printEvent(e);
  log(
    `  stored payload orderId=${String(e.payload.data.orderId)} (first delivery wins)`,
  );
  log(
    `  RESULT: ${e.processedOrders.length === 1 ? 'PASS' : 'FAIL'} - exactly one processed_orders row`,
  );
}

async function temporary() {
  title('Temporary failure: simulate=fail_then_succeed:2');
  const id = `evt_temp_${run}`;
  await send(id, { orderId: 'ORD-2001', simulate: 'fail_then_succeed:2' });
  const [e] = await waitTerminal([id]);
  printEvent(e);
  log(
    `  RESULT: ${e.status === 'PROCESSED' && e.attempt_count === 3 ? 'PASS' : 'FAIL'} - failed twice with backoff, succeeded on attempt 3`,
  );
}

async function permanent() {
  title('Permanent failure: simulate=always_fail');
  const id = `evt_perm_${run}`;
  await send(id, { orderId: 'ORD-3001', simulate: 'always_fail' });
  log('  waiting for retries with exponential backoff (~15s with defaults)...');
  const [e] = await waitTerminal([id]);
  printEvent(e);
  log('  waiting 10s to confirm no further attempts...');
  await sleep(10_000);
  const after = await getEvent(id);
  log(
    `  attempts after 10s: ${after.attempt_count} (unchanged: ${after.attempt_count === e.attempt_count})`,
  );
  log(
    `  RESULT: ${after.status === 'FAILED' && after.attempt_count === e.attempt_count ? 'PASS' : 'FAIL'} - retries stopped at the cap`,
  );
  log(
    `  Manual retry: POST ${API}/events/${id}/retry  (or the Retry button on http://localhost:3001)`,
  );
}

async function parallel() {
  title('Parallel processing: 8 x simulate=slow:5');
  const ids = Array.from({ length: 8 }, (_, i) => `evt_par_${run}_${i}`);
  const started = Date.now();
  await Promise.all(
    ids.map((id, i) => send(id, { orderId: `ORD-40${i}`, simulate: 'slow:5' })),
  );
  await sleep(1500);
  const s = await stats();
  log(`  in flight right now (${s.inFlight.length}):`);
  for (const f of s.inFlight) log(`    ${f.event_id} -> ${f.locked_by}`);
  const events = await waitTerminal(ids);
  const elapsed = (Date.now() - started) / 1000;
  const workers = new Set(
    events.flatMap((e) => e.attempts.map((a) => a.worker_id.split('/')[0])),
  );
  for (const e of events) printEvent(e);
  log(
    `  8 x 5s of work finished in ${elapsed.toFixed(1)}s (sequential would be 40s) across ${[...workers].join(', ')}`,
  );
  log(
    `  RESULT: ${elapsed < 20 && workers.size > 1 ? 'PASS' : 'CHECK'} - independent events processed concurrently by multiple workers`,
  );
}

async function crash() {
  title('Worker crash: simulate=slow:30, then docker kill the owning worker');
  const id = `evt_crash_${run}`;
  await send(id, { orderId: 'ORD-5001', simulate: 'slow:30' });
  let e = await getEvent(id);
  while (e.status !== 'PROCESSING') {
    await sleep(300);
    e = await getEvent(id);
  }
  const owner = e.locked_by!;
  const container = `surpluss-${owner.split('/')[0]}`;
  log(`  ${id} is being processed by ${owner}`);
  log(`\n  >>> In another terminal run:   docker kill ${container}\n`);
  log(
    '  Watching (lease expiry is 15s by default; another worker then takes over)...',
  );
  let last = '';
  const deadline = Date.now() + 5 * 60_000;
  while (!TERMINAL.has(e.status)) {
    if (Date.now() > deadline) throw new Error('timed out');
    await sleep(1000);
    e = await getEvent(id);
    const line = `${e.status} owner=${e.locked_by ?? '-'} attempts=${e.attempt_count}`;
    if (line !== last)
      log(`  ${new Date().toISOString().slice(11, 19)} ${line}`);
    last = line;
  }
  printEvent(e);
  const recovered = e.attempts.some((a) => a.result === 'ABANDONED');
  log(
    `  RESULT: ${e.status === 'PROCESSED' && e.processedOrders.length === 1 ? 'PASS' : 'FAIL'} - ` +
      (recovered
        ? 'recovered by another worker, one processed_orders row'
        : 'completed (worker was not killed?)'),
  );
  log(
    `  Restart the killed worker with: docker compose up -d ${owner.split('/')[0]}`,
  );
}

async function awkward() {
  title('Awkward values: fail_then_succeed:50 (> cap), slow:25 (> 15s lease)');
  const a = `evt_cap_${run}`;
  const b = `evt_longslow_${run}`;
  await send(a, { orderId: 'ORD-6001', simulate: 'fail_then_succeed:50' });
  await send(b, { orderId: 'ORD-6002', simulate: 'slow:25' });
  const [ea, eb] = await waitTerminal([a, b], 180_000);
  printEvent(ea);
  printEvent(eb);
  log(
    `  RESULT: ${ea.status === 'FAILED' ? 'PASS' : 'FAIL'} - cap honoured; manual retries would continue at attempt ${ea.attempt_count + 1}`,
  );
  log(
    `  RESULT: ${eb.status === 'PROCESSED' && eb.attempt_count === 1 ? 'PASS' : 'FAIL'} - heartbeats kept the lease alive for a 25s job with a 15s lease`,
  );
}

function pct(sorted: number[], p: number) {
  return sorted[
    Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))
  ];
}

async function burst() {
  title('Burst: 500 events at once (mixed simulate values)');
  const before = await stats();
  const mix = (i: number) =>
    i % 20 === 0
      ? 'always_fail'
      : i % 20 === 1
        ? 'slow:2'
        : i % 10 === 2
          ? 'fail_then_succeed:1'
          : 'ok';
  const ids = Array.from({ length: 500 }, (_, i) => `evt_burst_${run}_${i}`);
  const latencies: number[] = [];
  const t0 = Date.now();
  const results = await Promise.all(
    ids.map(async (id, i) => {
      const s = Date.now();
      const r = await send(id, { orderId: `ORD-B${i}`, simulate: mix(i) });
      latencies.push(Date.now() - s);
      return r.status;
    }),
  );
  latencies.sort((x, y) => x - y);
  log(
    `  500 POSTs in ${Date.now() - t0}ms; statuses: ${[...new Set(results)].join(',')}; ` +
      `latency p50=${pct(latencies, 50)}ms p95=${pct(latencies, 95)}ms max=${latencies.at(-1)}ms`,
  );

  // While workers chew through the backlog, keep probing the API.
  const probes: number[] = [];
  for (;;) {
    const s0 = Date.now();
    const s = await stats();
    probes.push(Date.now() - s0);
    const open = s.total - s.byStatus.PROCESSED - s.byStatus.FAILED;
    log(
      `  ${((Date.now() - t0) / 1000).toFixed(1).padStart(5)}s  open=${String(open).padStart(3)}  PROCESSED=${s.byStatus.PROCESSED} FAILED=${s.byStatus.FAILED} in-flight=${s.inFlight.length}  (/stats took ${probes.at(-1)}ms)`,
    );
    if (open === 0) {
      const processedDelta = s.byStatus.PROCESSED - before.byStatus.PROCESSED;
      const rowsDelta = s.processedOrders - before.processedOrders;
      probes.sort((x, y) => x - y);
      log(
        `  all events terminal after ${((Date.now() - t0) / 1000).toFixed(1)}s; API probe p95=${pct(probes, 95)}ms`,
      );
      log(
        `  new PROCESSED=${processedDelta}, new processed_orders rows=${rowsDelta}, new FAILED=${s.byStatus.FAILED - before.byStatus.FAILED} (the 25 always_fail events)`,
      );
      log(
        `  RESULT: ${processedDelta === rowsDelta ? 'PASS' : 'FAIL'} - every event terminal, one row per processed event`,
      );
      return;
    }
    await sleep(1000);
  }
}

async function show(id: string) {
  printEvent(await getEvent(id));
}

const scenarios: Record<string, () => Promise<void>> = {
  duplicate,
  temporary,
  permanent,
  parallel,
  crash,
  awkward,
  burst,
  all: async () => {
    for (const s of [duplicate, temporary, parallel, permanent, awkward, burst])
      await s();
    log(
      '\n(The crash scenario needs you to run docker kill, so it is not part of "all".)',
    );
  },
};

async function main() {
  const [name, arg] = process.argv.slice(2);
  if (name === 'show' && arg) return show(arg);
  const fn = scenarios[name ?? ''];
  if (!fn) {
    log(`usage: demo <${Object.keys(scenarios).join('|')}> | show <eventId>`);
    process.exit(1);
  }
  await fn();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
