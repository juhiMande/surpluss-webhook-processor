import { Module } from '@nestjs/common';

import { DatabaseModule } from './db/database.module.js';
import { EventsController } from './events/events.controller.js';
import { WebhookController } from './webhook/webhook.controller.js';

@Module({
  imports: [DatabaseModule],
  controllers: [WebhookController, EventsController],
})
export class AppModule {}
