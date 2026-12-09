import {
  Global,
  Inject,
  Module,
  type OnApplicationShutdown,
} from '@nestjs/common';
import type { Kysely } from 'kysely';

import { APP_CONFIG, loadConfig, type AppConfig } from '../config.js';
import { EventsRepository } from '../events/events.repository.js';
import { createDatabase, DATABASE } from './database.js';
import type { Database } from './schema.js';

/** Provides config, the Kysely instance and the repository to both the API and the workers. */
@Global()
@Module({
  providers: [
    { provide: APP_CONFIG, useFactory: loadConfig },
    {
      provide: DATABASE,
      inject: [APP_CONFIG],
      useFactory: (config: AppConfig) =>
        createDatabase(
          config.databaseUrl,
          Number(process.env.DB_POOL_SIZE ?? 10),
        ),
    },
    {
      provide: EventsRepository,
      inject: [DATABASE],
      useFactory: (db: Kysely<Database>) => new EventsRepository(db),
    },
  ],
  exports: [APP_CONFIG, DATABASE, EventsRepository],
})
export class DatabaseModule implements OnApplicationShutdown {
  constructor(@Inject(DATABASE) private readonly db: Kysely<Database>) {}

  async onApplicationShutdown() {
    await this.db.destroy();
  }
}
