import {
  Body,
  Controller,
  HttpCode,
  HttpStatus,
  Inject,
  Post,
} from '@nestjs/common';

import { EventsRepository } from '../events/events.repository.js';
import { CreateWebhookDto } from './create-webhook.dto.js';

@Controller('webhooks')
export class WebhookController {
  constructor(
    @Inject(EventsRepository) private readonly events: EventsRepository,
  ) {}

  /**
   * Persists the event, then acknowledges. 202 for new and duplicate deliveries
   * alike: the sender only needs to know we have it. Processing happens in the
   * worker containers, never in this request.
   */
  @Post()
  @HttpCode(HttpStatus.ACCEPTED)
  async receive(@Body() dto: CreateWebhookDto) {
    const { duplicate } = await this.events.ingest({
      eventId: dto.eventId,
      type: dto.type,
      data: dto.data,
    });
    return { accepted: true, eventId: dto.eventId, duplicate };
  }
}
