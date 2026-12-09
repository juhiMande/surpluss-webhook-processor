import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';

import { WorkerAppModule } from './worker/worker-app.module.js';

async function bootstrap() {
  // No HTTP server: a worker is just an application context running claim loops.
  const app = await NestFactory.createApplicationContext(WorkerAppModule);
  app.enableShutdownHooks();
}

void bootstrap();
