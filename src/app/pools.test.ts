import { randomUUID } from 'node:crypto';
import { Writable } from 'node:stream';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { commentWebhook, sign } from '../../tests/support/webhooks.ts';
import { startStopwatch } from '#clock/clock';
import { createDb, pgErrorCode } from '#db/connection';
import { decodeWebhook } from '#ingest/decode';
import { ingestRequest } from '#ingest/ingest-request';
import { buildApi } from './api-app.ts';
import { loadConfig } from './config.ts';
import { createLogger } from './logger.ts';
import { createPools } from './pools.ts';

const T0 = new Date('2026-01-01T00:00:00Z');
const SECRET = 'app-secret';
let database: TestDatabase;
beforeAll(async () => {
  database = await startTestDatabase();
});
afterAll(async () => {
  await database?.stop();
});

function config() {
  return loadConfig(
    {
      DATABASE_URL: database.url,
      META_APP_SECRET: SECRET,
      META_VERIFY_TOKEN: 'verify',
      GATEWAY_TOKEN_SECRET: 'gateway',
      READINESS_DRAIN_WAIT_MS: '1',
    },
    'api',
  );
}

describe('API pools', () => {
  it('uses distinct configured pool sizes for each role', async () => {
    const cfg = config();
    const api = createPools(cfg, 'api');
    const worker = createPools(cfg, 'worker');
    try {
      expect(api.ingest?.options.max).toBe(8);
      expect(api.management?.options.max).toBe(2);
      expect(worker.worker?.options.max).toBe(5);
    } finally {
      await Promise.all([api.ingest?.end(), api.management?.end(), worker.worker?.end()]);
    }
  });
  it('times out real ingest on a locked duplicate and returns a webhook 500', async () => {
    const cfg = config();
    const pools = createPools(cfg, 'api');
    if (!pools.ingest || !pools.management) throw new Error('missing API pools');
    const chunks: string[] = [];
    const log = createLogger({
      level: 'info',
      destination: new Writable({
        write(chunk: Buffer, _encoding, callback) {
          chunks.push(chunk.toString());
          callback();
        },
      }),
    });
    const service = await buildApi({
      config: cfg,
      pools: { ingest: pools.ingest, management: pools.management },
      clock: new FakeClock(T0),
      log,
    });
    const payload = commentWebhook({
      accountId: 'acct',
      commentId: 'locked-comment',
      postId: 'post',
      fromId: 'sender',
      text: 'pricing',
      timeSec: 1767225600,
    });
    const raw = Buffer.from(JSON.stringify(payload));
    const events = decodeWebhook(payload, { receivedAt: T0, newId: randomUUID }).events;
    const locked = await database.pool.connect();
    await locked.query('BEGIN');
    try {
      await locked.query(
        "INSERT INTO inbox_events (id,platform,account_id,event_kind,external_id,event_at,received_at,sender_id,payload) VALUES ($1,'instagram','acct','comment','locked-comment',$2,$2,'sender','{}')",
        [randomUUID(), T0],
      );
      await locked.query(
        "SELECT id FROM inbox_events WHERE external_id = 'locked-comment' FOR UPDATE",
      );
      const stopwatch = startStopwatch();
      const error: unknown = await ingestRequest(
        createDb(pools.ingest),
        events,
        cfg.pools.ingestStatementTimeoutMs,
      ).then(
        () => null,
        (err: unknown) => err,
      );
      expect(pgErrorCode(error)).toBe('57014');
      expect(stopwatch.elapsedMs()).toBeLessThan(3000);
      const response = await service.app.inject({
        method: 'POST',
        url: '/webhooks/instagram',
        payload: raw,
        headers: { 'content-type': 'application/json', 'x-hub-signature-256': sign(raw, SECRET) },
      });
      expect(response.statusCode).toBe(500);
      expect(chunks.join('')).toContain('57014');
    } finally {
      await locked.query('ROLLBACK');
      locked.release();
      await service.shutdown();
    }
  }, 15_000);
});
