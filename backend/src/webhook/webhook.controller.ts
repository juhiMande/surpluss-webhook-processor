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

  // save first, then 202 (same for duplicates). workers do the processing.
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
