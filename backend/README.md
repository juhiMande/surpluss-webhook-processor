# Backend

NestJS API, workers, migrations and demo CLI. See the [root README](../README.md) for architecture, setup and tests.

```bash
npm install
npm run build
npm run migrate        # needs DATABASE_URL
npm start              # API on :3000
npm run start:worker   # one worker process (WORKER_NAME=worker-1)
npm test               # needs TEST_DATABASE_URL (see root README)
```
