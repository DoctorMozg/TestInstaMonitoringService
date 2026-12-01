import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import pino from 'pino';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { FakeClock } from '../support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../support/postgres.ts';
import { commentWebhook, sign } from '../support/webhooks.ts';
import { buildApi } from '#app/api-app';
import { loadConfig } from '#app/config';
import { buildWorker } from '#app/worker-app';
import { upsertAccountOnPublish } from '#db/accounts';
import { createAutomation } from '#db/automations';
import { withTx } from '#db/connection';
import { createFakePlatform } from '#platform/fake/fake-platform';

const now = new Date('2026-01-01T00:00:00Z');
const log = pino({ enabled: false });
let db: TestDatabase;
beforeAll(async () => {
  db = await startTestDatabase();
});
afterAll(async () => {
  await db?.stop();
});

describe('ADR-0004 worker topology', () => {
  it('acknowledges webhooks while a send blocks and drains the in-flight attempt', async () => {
    const clock = new FakeClock(now);
    const fake = createFakePlatform({ clock });
    fake.blockForever('replyToComment');
    const config = {
      ...loadConfig(
        {
          DATABASE_URL: db.url,
          PLATFORM_ADAPTER: 'fake',
          META_APP_SECRET: 'secret',
          META_VERIFY_TOKEN: 'verify',
          GATEWAY_TOKEN_SECRET: 'gateway',
          READINESS_DRAIN_WAIT_MS: '1',
          POLL_MIN_MS: '10',
          POLL_MAX_MS: '20',
        },
        'dev',
      ),
      workerHealthPort: 0,
    };
    config.runner.drainTimeoutMs = 2000;
    config.runner.drainAbortMarginMs = 1500;
    const automationId = randomUUID();
    const versionId = randomUUID();
    const definition: unknown = JSON.parse(
      readFileSync(new URL('../fixtures/definitions/reference-flow.json', import.meta.url), 'utf8'),
    );
    await withTx(db.db, async (tx) => {
      await createAutomation(tx, {
        id: automationId,
        versionId,
        accountId: 'account',
        name: 'test',
        definition,
        now,
      });
      await upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: 'account',
        now,
        buckets: config.buckets,
      });
    });
    const worker = await buildWorker({
      config,
      pool: new pg.Pool({ connectionString: db.url }),
      clock,
      log,
      gateway: fake.gateway,
    });
    const api = await buildApi({
      config,
      pools: {
        ingest: new pg.Pool({ connectionString: db.url }),
        management: new pg.Pool({ connectionString: db.url }),
      },
      clock,
      log,
    });
    try {
      worker.start();
      const payload = Buffer.from(
        JSON.stringify(
          commentWebhook({
            accountId: 'account',
            commentId: 'other',
            postId: 'post',
            fromId: 'person',
            text: 'pricing',
            timeSec: 1767225600,
          }),
        ),
      );
      const response = await Promise.race([
        api.app.inject({
          method: 'POST',
          url: '/webhooks/instagram',
          payload,
          headers: {
            'content-type': 'application/json',
            'x-hub-signature-256': sign(payload, 'secret'),
          },
        }),
        delay(2000).then(() => {
          throw new Error('webhook acknowledgement timed out');
        }),
      ]);
      expect(response.statusCode).toBe(200);
      for (let i = 0; i < 300 && fake.calls.length === 0; i++) await delay(10);
      expect(fake.calls.some((call) => call.method === 'replyToComment')).toBe(true);
      const blockedResponse = await Promise.race([
        api.app.inject({
          method: 'POST',
          url: '/webhooks/instagram',
          payload,
          headers: {
            'content-type': 'application/json',
            'x-hub-signature-256': sign(payload, 'secret'),
          },
        }),
        delay(2000).then(() => {
          throw new Error('webhook blocked by send');
        }),
      ]);
      expect(blockedResponse.statusCode).toBe(200);
      const run = await db.sql
        .selectFrom('runs')
        .select('id')
        .where('trigger_comment_id', '=', 'other')
        .executeTakeFirstOrThrow();
      await Promise.race([
        worker.shutdown(),
        delay(2500).then(() => {
          throw new Error('shutdown exceeded bound');
        }),
      ]);
      const attempts = await db.sql
        .selectFrom('step_executions')
        .select('status')
        .where('run_id', '=', run.id)
        .execute();
      expect(attempts.map((row) => row.status)).toContain('unknown');
      expect(attempts.map((row) => row.status)).not.toContain('in_flight');
    } finally {
      await Promise.all([worker.shutdown(), api.shutdown()]);
    }
  });
});
