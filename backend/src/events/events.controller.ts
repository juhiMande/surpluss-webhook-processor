import {
  BadRequestException,
  ConflictException,
  Controller,
  Get,
  HttpCode,
  HttpStatus,
  Inject,
  NotFoundException,
  Param,
  Post,
  Query,
} from '@nestjs/common';

import type { EventStatus } from '../db/schema.js';
import { EventsRepository } from './events.repository.js';

const STATUSES: EventStatus[] = [
  'RECEIVED',
  'PROCESSING',
  'RETRY_WAIT',
  'PROCESSED',
  'FAILED',
];

/** Read side for the operations page and demo scripts, plus manual retry. */
@Controller()
export class EventsController {
  constructor(
    @Inject(EventsRepository) private readonly events: EventsRepository,
  ) {}

  @Get('health')
  health() {
    return { ok: true };
  }

  @Get('stats')
  stats() {
    return this.events.stats();
  }

  @Get('events')
  list(
    @Query('status') status?: string,
    @Query('limit') limit?: string,
    @Query('offset') offset?: string,
  ) {
    if (status && !STATUSES.includes(status as EventStatus)) {
      throw new BadRequestException(
        `status must be one of ${STATUSES.join(', ')}`,
      );
    }
    const n = Math.min(Math.max(Number(limit ?? 100) || 100, 1), 500);
    return this.events.listEvents({
      status: (status as EventStatus) || undefined,
      limit: n,
      offset: Math.max(Number(offset ?? 0) || 0, 0),
    });
  }

  @Get('events/:eventId')
  async get(@Param('eventId') eventId: string) {
    const event = await this.events.getEvent(eventId);
    if (!event) throw new NotFoundException(`Event ${eventId} not found`);
    return event;
  }

  @Post('events/:eventId/retry')
  @HttpCode(HttpStatus.ACCEPTED)
  async retry(@Param('eventId') eventId: string) {
    const result = await this.events.manualRetry(eventId);
    if (result === 'NOT_FOUND')
      throw new NotFoundException(`Event ${eventId} not found`);
    if (result === 'NOT_FAILED') {
      throw new ConflictException(
        'Only events in FAILED status can be manually retried',
      );
    }
    return { eventId, status: 'RETRY_WAIT' };
  }
}
