/**
 * All runtime configuration, read once from the environment.
 * Every value has a sensible default so `docker compose up` works with no .env file.
 */
export interface AppConfig {
  databaseUrl: string;
  port: number;
  /** Attempts allowed per retry cycle (a manual retry starts a fresh cycle). */
  maxAttempts: number;
  /** Backoff: delay = min(base * 2^(n-1), max), with jitter. */
  retryBaseDelayMs: number;
  retryMaxDelayMs: number;
  /** How long a claim is valid without a heartbeat. */
  leaseMs: number;
  /** How often a worker extends the lease of the event it is processing. */
  heartbeatMs: number;
  /** How long an idle worker slot waits before polling again. */
  pollIntervalMs: number;
  /** Concurrent processing slots inside one worker process. */
  workerConcurrency: number;
  /** Human-readable worker name (the container name in Docker Compose). */
  workerName: string;
  /** On SIGTERM, how long to let in-flight events finish before releasing them. */
  shutdownGraceMs: number;
}

function int(name: string, fallback: number, min = 0): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < min) {
    throw new Error(`Invalid ${name}=${raw}: expected an integer >= ${min}`);
  }
  return value;
}

export function loadConfig(): AppConfig {
  const config: AppConfig = {
    databaseUrl:
      process.env.DATABASE_URL ??
      'postgresql://webhook_user:local_dev_password@localhost:5432/webhook_db',
    port: int('PORT', 3000, 1),
    maxAttempts: int('MAX_ATTEMPTS', 5, 1),
    retryBaseDelayMs: int('RETRY_BASE_DELAY_MS', 1000),
    retryMaxDelayMs: int('RETRY_MAX_DELAY_MS', 30_000),
    leaseMs: int('WORKER_LEASE_MS', 15_000, 1000),
    heartbeatMs: int('WORKER_HEARTBEAT_MS', 5_000, 100),
    pollIntervalMs: int('WORKER_POLL_INTERVAL_MS', 500, 10),
    workerConcurrency: int('WORKER_CONCURRENCY', 4, 1),
    workerName: process.env.WORKER_NAME ?? 'worker',
    shutdownGraceMs: int('WORKER_SHUTDOWN_GRACE_MS', 8_000),
  };

  if (config.heartbeatMs >= config.leaseMs) {
    throw new Error('WORKER_HEARTBEAT_MS must be smaller than WORKER_LEASE_MS');
  }
  return config;
}

export const APP_CONFIG = Symbol('APP_CONFIG');
