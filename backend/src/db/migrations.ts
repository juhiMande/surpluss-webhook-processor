import { sql, type Kysely } from 'kysely';
import type { Migration, MigrationProvider } from 'kysely/migration';

// migrations kept in code so dist/ works on its own and tests use the same ones
const migrations: Record<string, Migration> = {
  '001_init': {
    async up(db: Kysely<any>) {
      await sql`
        CREATE TABLE webhook_events (
          event_id              TEXT PRIMARY KEY,
          type                  TEXT NOT NULL,
          payload               JSONB NOT NULL,
          status                TEXT NOT NULL DEFAULT 'RECEIVED'
                                CHECK (status IN ('RECEIVED','PROCESSING','RETRY_WAIT','PROCESSED','FAILED')),
          attempt_count         INTEGER NOT NULL DEFAULT 0,
          cycle_attempts        INTEGER NOT NULL DEFAULT 0,
          available_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
          locked_by             TEXT,
          lease_expires_at      TIMESTAMPTZ,
          last_error            TEXT,
          duplicate_deliveries  INTEGER NOT NULL DEFAULT 0,
          manual_retries        INTEGER NOT NULL DEFAULT 0,
          received_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
          updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
          completed_at          TIMESTAMPTZ,
          -- PROCESSING <=> has owner + lease
          CONSTRAINT processing_has_lease CHECK (
            (status = 'PROCESSING') = (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)
          )
        )
      `.execute(db);

      // partial indexes for the claim query
      await sql`
        CREATE INDEX webhook_events_ready_idx ON webhook_events (available_at)
        WHERE status IN ('RECEIVED', 'RETRY_WAIT')
      `.execute(db);
      await sql`
        CREATE INDEX webhook_events_lease_idx ON webhook_events (lease_expires_at)
        WHERE status = 'PROCESSING'
      `.execute(db);
      await sql`CREATE INDEX webhook_events_received_idx ON webhook_events (received_at DESC)`.execute(
        db,
      );

      // event_id is PK -> max one row per event no matter what
      await sql`
        CREATE TABLE processed_orders (
          event_id      TEXT PRIMARY KEY REFERENCES webhook_events(event_id),
          order_id      TEXT NOT NULL,
          processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
        )
      `.execute(db);

      await sql`
        CREATE TABLE processing_attempts (
          id              BIGSERIAL PRIMARY KEY,
          event_id        TEXT NOT NULL REFERENCES webhook_events(event_id),
          attempt_number  INTEGER NOT NULL,
          worker_id       TEXT NOT NULL,
          started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
          finished_at     TIMESTAMPTZ,
          result          TEXT NOT NULL DEFAULT 'RUNNING'
                          CHECK (result IN ('RUNNING','SUCCEEDED','FAILED','ABANDONED')),
          error           TEXT,
          UNIQUE (event_id, attempt_number)
        )
      `.execute(db);
    },
    async down(db: Kysely<any>) {
      await sql`DROP TABLE processing_attempts, processed_orders, webhook_events`.execute(
        db,
      );
    },
  },
};

export const migrationProvider: MigrationProvider = {
  getMigrations: async () => migrations,
};
