import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';

import { WorkerAppModule } from './worker/worker-app.module.js';

async function bootstrap() {
  // no http server for workers
  const app = await NestFactory.createApplicationContext(WorkerAppModule);
  app.enableShutdownHooks();
}

void bootstrap();
