import {
  Inject,
  Injectable,
  Logger,
  type BeforeApplicationShutdown,
  type OnApplicationBootstrap,
} from '@nestjs/common';
import { randomBytes } from 'node:crypto';

import { APP_CONFIG, type AppConfig } from '../config.js';
import { EventProcessor } from '../events/event-processor.js';
import { EventsRepository } from '../events/events.repository.js';
import { abortableSleep } from '../events/simulate.js';

// Runs WORKER_CONCURRENCY loops in this process. Each loop gets its own id like
// worker-1/3f9a/s0 (container / process / slot) - that's what shows in locked_by.
@Injectable()
export class WorkerRunnerService
  implements OnApplicationBootstrap, BeforeApplicationShutdown
{
  private readonly logger = new Logger('WorkerRunner');
  // random suffix so a restarted container counts as a new worker
  private readonly instance = randomBytes(2).toString('hex');
  private readonly stopPolling = new AbortController();
  private readonly abortInFlight = new AbortController();
  private loops: Promise<void>[] = [];
  private inFlight = 0;

  constructor(
    @Inject(EventsRepository) private readonly repo: EventsRepository,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
  ) {}

  onApplicationBootstrap() {
    for (let slot = 0; slot < this.config.workerConcurrency; slot++) {
      const workerId = `${this.config.workerName}/${this.instance}/s${slot}`;
      const processor = new EventProcessor(this.repo, this.config, workerId);
      this.loops.push(this.loop(processor));
    }
    this.logger.log(
      `${this.config.workerName}/${this.instance} started with ${this.config.workerConcurrency} slots ` +
        `(lease ${this.config.leaseMs}ms, heartbeat ${this.config.heartbeatMs}ms, max attempts ${this.config.maxAttempts})`,
    );
  }

  private async loop(processor: EventProcessor) {
    while (!this.stopPolling.signal.aborted) {
      try {
        this.inFlight++;
        let outcome;
        try {
          outcome = await processor.runOnce(this.abortInFlight.signal);
        } finally {
          this.inFlight--;
        }
        if (outcome === 'idle') await this.idle(this.config.pollIntervalMs);
      } catch (err) {
        // e.g. db down. anything we claimed gets picked up again after the lease expires
        this.logger.error(
          `${processor.workerId}: ${err instanceof Error ? err.stack : String(err)}`,
        );
        await this.idle(1000);
      }
    }
  }

  private async idle(ms: number) {
    await abortableSleep(ms, this.stopPolling.signal).catch(() => undefined);
  }

  // docker stop: stop claiming, give running events some time, then release them
  async beforeApplicationShutdown(signal?: string) {
    this.logger.log(
      `shutdown (${signal ?? 'no signal'}): ${this.inFlight} attempt(s) in flight`,
    );
    this.stopPolling.abort();

    const finished = Promise.all(this.loops);
    const graceful = await Promise.race([
      finished.then(() => true),
      abortableSleep(this.config.shutdownGraceMs).then(() => false),
    ]);
    if (!graceful) {
      this.logger.warn(
        'grace period over; releasing in-flight events back to the queue',
      );
      this.abortInFlight.abort('shutdown');
      await finished;
    }
    this.logger.log('worker stopped');
  }
}
