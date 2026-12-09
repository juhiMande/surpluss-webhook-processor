import { Logger } from '@nestjs/common';

import type { AppConfig } from '../config.js';
import type { ClaimedEvent, EventsRepository } from './events.repository.js';
import {
  AbortedError,
  ProcessingError,
  parseSimulation,
  runSimulation,
} from './simulate.js';

export type ProcessorConfig = Pick<
  AppConfig,
  | 'maxAttempts'
  | 'retryBaseDelayMs'
  | 'retryMaxDelayMs'
  | 'leaseMs'
  | 'heartbeatMs'
>;

export type RunOutcome =
  | 'idle' // nothing to claim
  | 'exhausted' // recovered an expired lease with no budget left -> FAILED
  | 'PROCESSED'
  | 'RETRY_WAIT'
  | 'FAILED'
  | 'LOST' // lease lost to another worker; our result was discarded
  | 'RELEASED'; // handed back during shutdown

export const LEASE_LOST = 'lease-lost';
export const SHUTDOWN = 'shutdown';

/** Exponential backoff with jitter (50-100% of the nominal delay). */
export function backoffDelay(
  cycleAttempt: number,
  baseMs: number,
  maxMs: number,
  random: () => number = Math.random,
): number {
  const nominal = Math.min(baseMs * 2 ** Math.max(0, cycleAttempt - 1), maxMs);
  return Math.round(nominal * (0.5 + random() * 0.5));
}

/**
 * Claims one event and drives it through a single attempt, including the lease
 * heartbeat. Independent of Nest so the tests can run many of these side by side
 * against a real database.
 */
export class EventProcessor {
  private readonly logger: Logger;

  constructor(
    private readonly repo: EventsRepository,
    private readonly config: ProcessorConfig,
    readonly workerId: string,
  ) {
    this.logger = new Logger(workerId);
  }

  async runOnce(shutdownSignal?: AbortSignal): Promise<RunOutcome> {
    const claim = await this.repo.claimNext(
      this.workerId,
      this.config.leaseMs,
      this.config.maxAttempts,
    );
    if (claim.kind === 'none') return 'idle';
    if (claim.kind === 'exhausted') {
      this.logger.warn(
        `${claim.eventId}: recovered expired lease, retry budget exhausted -> FAILED`,
      );
      return 'exhausted';
    }
    return this.process(claim.event, shutdownSignal);
  }

  async process(
    event: ClaimedEvent,
    shutdownSignal?: AbortSignal,
  ): Promise<RunOutcome> {
    const { eventId, attemptNumber } = event;
    this.logger.log(
      `claimed ${eventId} attempt #${attemptNumber}` +
        (event.recoveredFrom ? ` (recovered from ${event.recoveredFrom})` : ''),
    );

    const controller = new AbortController();
    const onShutdown = () => controller.abort(SHUTDOWN);
    if (shutdownSignal?.aborted) onShutdown();
    shutdownSignal?.addEventListener('abort', onShutdown, { once: true });

    const heartbeat = this.startHeartbeat(event, controller);
    try {
      const data = event.payload.data ?? {};
      const orderId = data.orderId;
      if (typeof orderId !== 'string' || orderId.trim() === '') {
        throw new ProcessingError(
          'data.orderId must be a non-empty string',
          false,
        );
      }

      await runSimulation(
        parseSimulation(data.simulate),
        attemptNumber,
        controller.signal,
      );
      if (controller.signal.aborted)
        throw new AbortedError(controller.signal.reason);

      const result = await this.repo.complete(event, orderId);
      if (result === 'LOST') {
        this.logger.warn(
          `${eventId}: lost ownership before commit; result discarded`,
        );
        return 'LOST';
      }
      this.logger.log(`${eventId}: PROCESSED on attempt #${attemptNumber}`);
      return 'PROCESSED';
    } catch (err) {
      return this.handleError(event, err);
    } finally {
      clearInterval(heartbeat);
      shutdownSignal?.removeEventListener('abort', onShutdown);
    }
  }

  private startHeartbeat(event: ClaimedEvent, controller: AbortController) {
    let busy = false;
    return setInterval(() => {
      if (busy || controller.signal.aborted) return;
      busy = true;
      this.repo
        .heartbeat(event, this.config.leaseMs)
        .then((owned) => {
          if (!owned) {
            this.logger.warn(
              `${event.eventId}: lease lost, aborting attempt #${event.attemptNumber}`,
            );
            controller.abort(LEASE_LOST);
          }
        })
        // A failed heartbeat (e.g. DB blip) is not fatal: the next one may succeed,
        // and if the lease does expire the fenced writes protect correctness.
        .catch((e) =>
          this.logger.error(`${event.eventId}: heartbeat error: ${String(e)}`),
        )
        .finally(() => {
          busy = false;
        });
    }, this.config.heartbeatMs);
  }

  private async handleError(
    event: ClaimedEvent,
    err: unknown,
  ): Promise<RunOutcome> {
    if (err instanceof AbortedError) {
      if (err.reason === SHUTDOWN) {
        const released = await this.repo.release(
          event,
          'Worker shut down mid-attempt; event released',
        );
        this.logger.warn(`${event.eventId}: released on shutdown`);
        return released ? 'RELEASED' : 'LOST';
      }
      return 'LOST';
    }

    const message = err instanceof Error ? err.message : String(err);
    const retryable = err instanceof ProcessingError ? err.retryable : true;
    const delayMs = backoffDelay(
      event.cycleAttempts,
      this.config.retryBaseDelayMs,
      this.config.retryMaxDelayMs,
    );
    const outcome = await this.repo.fail(event, {
      error: message,
      retryable,
      maxAttempts: this.config.maxAttempts,
      cycleAttempts: event.cycleAttempts,
      delayMs,
    });

    if (outcome === 'RETRY_WAIT') {
      this.logger.warn(
        `${event.eventId}: attempt #${event.attemptNumber} failed (${message}); retry in ${delayMs}ms`,
      );
    } else if (outcome === 'FAILED') {
      this.logger.error(
        `${event.eventId}: permanently FAILED after attempt #${event.attemptNumber}: ${message}`,
      );
    } else {
      this.logger.warn(
        `${event.eventId}: lost ownership before recording failure`,
      );
    }
    return outcome;
  }
}
