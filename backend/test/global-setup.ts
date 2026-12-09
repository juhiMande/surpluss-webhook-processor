import pg from 'pg';

import { createDatabase, migrateToLatest } from '../src/db/database.js';
import { testDatabaseUrl } from './helpers.js';

/** Recreate the test database from scratch and apply migrations once per run. */
export default async function setup() {
  const url = new URL(testDatabaseUrl());
  const dbName = url.pathname.slice(1);
  const admin = new URL(url);
  admin.pathname = '/postgres';

  const client = new pg.Client({ connectionString: admin.toString() });
  await client.connect();
  await client.query(`DROP DATABASE IF EXISTS "${dbName}" WITH (FORCE)`);
  await client.query(`CREATE DATABASE "${dbName}"`);
  await client.end();

  const db = createDatabase(url.toString(), 1);
  await migrateToLatest(db);
  await db.destroy();
}
