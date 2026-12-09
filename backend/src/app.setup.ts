import { ValidationPipe, type INestApplication } from '@nestjs/common';

export function configureApp<T extends INestApplication>(app: T): T {
  app.useGlobalPipes(
    new ValidationPipe({
      whitelist: true, // strip unknown top-level fields instead of rejecting the webhook
      transform: true,
    }),
  );
  app.enableShutdownHooks();
  return app;
}
