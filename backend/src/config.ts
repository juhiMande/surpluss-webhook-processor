// env config. everything has a default so compose works without a .env
export interface AppConfig {
  databaseUrl: string;
  port: number;
  // per retry cycle, manual retry resets it
  maxAttempts: number;
  retryBaseDelayMs: number;
  retryMaxDelayMs: number;
  leaseMs: number;
  heartbeatMs: number;
  pollIntervalMs: number;
  // parallel loops per worker process
  workerConcurrency: number;
  // container name, e.g. worker-1
  workerName: string;
  // on SIGTERM wait this long before releasing in-flight events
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
