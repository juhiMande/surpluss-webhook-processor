import { Module } from '@nestjs/common';

import { DatabaseModule } from '../db/database.module.js';
import { WorkerRunnerService } from './worker-runner.service.js';

@Module({
  imports: [DatabaseModule],
  providers: [WorkerRunnerService],
})
export class WorkerAppModule {}
