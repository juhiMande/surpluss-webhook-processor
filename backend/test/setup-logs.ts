import { Logger } from '@nestjs/common';

// Keep test output readable; set TEST_LOGS=1 to see worker logs.
if (!process.env.TEST_LOGS) Logger.overrideLogger(false);
