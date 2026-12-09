import { loadConfig } from './config.js';
import { createDatabase, migrateToLatest } from './db/database.js';

/** Run by the one-shot `migrate` service before the API and workers start. */
async function main() {
  const db = createDatabase(loadConfig().databaseUrl, 1);
  try {
    // Retry briefly in case Postgres is still accepting its first connections.
    for (let i = 1; ; i++) {
      try {
        await migrateToLatest(db);
        break;
      } catch (err) {
        if (i >= 10) throw err;
        console.warn(`migration attempt ${i} failed: ${String(err)}; retrying`);
        await new Promise((r) => setTimeout(r, 1000));
      }
    }
  } finally {
    await db.destroy();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
