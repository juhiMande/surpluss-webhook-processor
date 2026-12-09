import { Kysely, PostgresDialect } from 'kysely';
import { Migrator } from 'kysely/migration';
import pg from 'pg';

import { migrationProvider } from './migrations.js';
import type { Database } from './schema.js';

// Return BIGINT (e.g. attempt ids, COUNT(*)) as JS numbers; our values stay far below 2^53.
pg.types.setTypeParser(pg.types.builtins.INT8, (v) => Number(v));

export const DATABASE = Symbol('DATABASE');

export function createDatabase(
  connectionString: string,
  poolSize = 10,
): Kysely<Database> {
  return new Kysely<Database>({
    dialect: new PostgresDialect({
      pool: new pg.Pool({ connectionString, max: poolSize }),
    }),
  });
}

export async function migrateToLatest(db: Kysely<Database>): Promise<void> {
  const migrator = new Migrator({ db, provider: migrationProvider });
  const { error, results } = await migrator.migrateToLatest();
  for (const r of results ?? []) {
    console.log(`migration ${r.migrationName}: ${r.status}`);
  }
  if (error) throw error;
}
