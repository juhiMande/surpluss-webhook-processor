import { loadConfig } from './config.js';
import { createDatabase, migrateToLatest } from './db/database.js';

// runs once (migrate service) before api + workers start
async function main() {
  const db = createDatabase(loadConfig().databaseUrl, 1);
  try {
    // postgres can be slow to accept connections on first boot, so retry a few times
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
