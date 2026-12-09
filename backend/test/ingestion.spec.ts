import type { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import type { Kysely } from 'kysely';
import request from 'supertest';

import { AppModule } from '../src/app.module.js';
import { configureApp } from '../src/app.setup.js';
import type { Database } from '../src/db/schema.js';
import { openDb, resetDb, testDatabaseUrl } from './helpers.js';

describe('POST /webhooks', () => {
  let app: INestApplication;
  let db: Kysely<Database>;

  beforeAll(async () => {
    process.env.DATABASE_URL = testDatabaseUrl();
    process.env.DB_POOL_SIZE = '20';
    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    app = configureApp(moduleRef.createNestApplication());
    await app.init();
    db = openDb();
  });

  afterAll(async () => {
    await app.close();
    await db.destroy();
  });

  beforeEach(() => resetDb(db));

  it('persists before acknowledging with 202', async () => {
    const res = await request(app.getHttpServer())
      .post('/webhooks')
      .send({
        eventId: 'evt_1',
        type: 'order.created',
        data: { orderId: 'ORD-1' },
      })
      .expect(202);
    expect(res.body).toEqual({
      accepted: true,
      eventId: 'evt_1',
      duplicate: false,
    });

    const row = await db
      .selectFrom('webhook_events')
      .selectAll()
      .executeTakeFirstOrThrow();
    expect(row).toMatchObject({ event_id: 'evt_1', status: 'RECEIVED' });
  });

  it('accepts 40 simultaneous deliveries of one eventId and stores exactly one event', async () => {
    const server = app.getHttpServer();
    const responses = await Promise.all(
      Array.from({ length: 40 }, (_, i) =>
        request(server)
          .post('/webhooks')
          .send({
            eventId: 'evt_dup',
            type: 'order.created',
            data: { orderId: 'ORD-1', delivery: i },
          }),
      ),
    );

    expect(responses.every((r) => r.status === 202)).toBe(true);
    expect(responses.filter((r) => r.body.duplicate === false)).toHaveLength(1);

    const rows = await db.selectFrom('webhook_events').selectAll().execute();
    expect(rows).toHaveLength(1);
    expect(rows[0].duplicate_deliveries).toBe(39);
  });

  it('keeps the first payload when an eventId is redelivered with a different payload', async () => {
    const server = app.getHttpServer();
    await request(server)
      .post('/webhooks')
      .send({
        eventId: 'evt_x',
        type: 'order.created',
        data: { orderId: 'FIRST' },
      })
      .expect(202);
    const second = await request(server)
      .post('/webhooks')
      .send({
        eventId: 'evt_x',
        type: 'order.updated',
        data: { orderId: 'SECOND' },
      })
      .expect(202);
    expect(second.body.duplicate).toBe(true);

    const row = await db
      .selectFrom('webhook_events')
      .selectAll()
      .executeTakeFirstOrThrow();
    expect(row.type).toBe('order.created');
    expect(row.payload.data.orderId).toBe('FIRST');
  });

  it('rejects malformed requests with 400 and stores nothing', async () => {
    await request(app.getHttpServer())
      .post('/webhooks')
      .send({ eventId: 'evt_bad', type: 'order.created' })
      .expect(400);
    expect(
      await db.selectFrom('webhook_events').selectAll().execute(),
    ).toHaveLength(0);
  });
});
