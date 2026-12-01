import { Writable } from 'node:stream';
import pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { commentWebhook, sign } from '../../tests/support/webhooks.ts';
import { signToken } from '#management/auth';
import { loadConfig } from './config.ts';
import { createLogger } from './logger.ts';
import { buildApi } from './api-app.ts';

const T0 = new Date('2026-01-01T00:00:00Z');
const SECRET = 'webhook-secret';
const GATEWAY = 'gateway-secret';
let database: TestDatabase;
let api: Awaited<ReturnType<typeof buildApi>> | undefined;
let pools: { ingest: pg.Pool; management: pg.Pool };
let lines: string[];

beforeAll(async () => {
  database = await startTestDatabase();
});
afterAll(async () => {
  await database?.stop();
});
beforeEach(async () => {
  await database.reset();
  lines = [];
  pools = {
    ingest: new pg.Pool({ connectionString: database.url }),
    management: new pg.Pool({ connectionString: database.url }),
  };
});
afterEach(async () => {
  if (api !== undefined) {
    await api.shutdown();
    api = undefined;
  } else {
    await Promise.all([pools.ingest.end(), pools.management.end()]);
  }
});

function config() {
  return loadConfig(
    {
      DATABASE_URL: database.url,
      META_APP_SECRET: SECRET,
      META_VERIFY_TOKEN: 'verify-token',
      GATEWAY_TOKEN_SECRET: GATEWAY,
      READINESS_DRAIN_WAIT_MS: '100',
    },
    'api',
  );
}
function logger() {
  return createLogger({
    level: 'info',
    destination: new Writable({
      write(chunk: Buffer, _encoding, callback) {
        lines.push(chunk.toString());
        callback();
      },
    }),
  });
}
async function setup(beforeReady?: (app: Awaited<ReturnType<typeof buildApi>>['app']) => void) {
  api = await buildApi({ config: config(), pools, clock: new FakeClock(T0), log: logger() });
  beforeReady?.(api.app);
  await api.app.ready();
  return api;
}

describe('API composition', () => {
  it('keeps webhook bytes isolated from management JSON parsing and auth', async () => {
    const service = await setup();
    const payload = commentWebhook({
      accountId: 'account',
      commentId: 'comment',
      postId: 'post',
      fromId: 'person',
      text: 'pricing',
      timeSec: 1767225600,
    });
    const raw = Buffer.from(` \n ${JSON.stringify(payload, null, 2)} \n`);
    const webhook = await service.app.inject({
      method: 'POST',
      url: '/webhooks/instagram',
      payload: raw,
      headers: { 'content-type': 'application/json', 'x-hub-signature-256': sign(raw, SECRET) },
    });
    expect(webhook.statusCode).toBe(200);
    expect(
      (await service.app.inject({ method: 'POST', url: '/v1/automations', payload: {} }))
        .statusCode,
    ).toBe(401);
    const token = signToken(
      { accountId: 'account', expiresAt: new Date(T0.getTime() + 60_000) },
      GATEWAY,
    );
    const management = await service.app.inject({
      method: 'POST',
      url: '/v1/automations',
      headers: { authorization: `Bearer ${token}` },
      payload: {
        name: 'Pricing',
        definition: {
          schemaVersion: 1,
          trigger: { type: 'comment.keyword', posts: 'all', keywords: ['pricing'], match: 'word' },
          steps: [
            { id: 'ack', type: 'reply_comment', text: 'Sent you a DM!' },
            {
              id: 'ask',
              type: 'collect_input',
              prompt: 'Email?',
              validator: 'email',
              saveAs: 'email',
              retryMessage: 'Try again',
              maxRetries: 2,
              timeout: '24h',
              onInvalidExhausted: 'end',
              onTimeout: 'end',
            },
            { id: 'link', type: 'send_message', text: 'https://example.com' },
          ],
        },
      },
    });
    expect(management.statusCode).toBe(201);
    expect(management.json()).toMatchObject({
      automation: { name: 'Pricing', accountId: 'account' },
    });
    const metric = await service.app.inject({ method: 'GET', url: '/metrics' });
    expect(metric.statusCode).toBe(200);
    expect(metric.body).toContain(
      'jobs_dead_total{kind="process_inbox",reason="malformed_payload"} 0',
    );
    expect(metric.body).toContain('webhook_acks_total{status="413"} 0');
  });
  it('reports readiness during drain and waits for in-flight requests', async () => {
    let release!: () => void;
    let entered!: () => void;
    const enteredPromise = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const service = await setup((app) => {
      app.get('/held', async () => {
        entered();
        await held;
        return { ok: true };
      });
    });
    const address = await service.app.listen({ port: 0, host: '127.0.0.1' });
    const request = fetch(`${address}/held`, {
      headers: { connection: 'close' },
      signal: AbortSignal.timeout(3000),
    });
    await Promise.race([
      enteredPromise,
      request.then((response) => {
        throw new Error(`held route returned ${String(response.status)} before entering`);
      }),
    ]);
    let closed = false;
    const shutdown = service.shutdown().then(() => {
      closed = true;
    });
    try {
      expect(service.isDraining()).toBe(true);
      const ready = await fetch(`${address}/readyz`, {
        headers: { connection: 'close' },
        signal: AbortSignal.timeout(3000),
      });
      expect(ready.status).toBe(503);
      await ready.text();
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(closed).toBe(false);
    } finally {
      release();
    }
    const response = await request;
    expect(response.status).toBe(200);
    await response.text();
    let timer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([
        shutdown,
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(() => reject(new Error('shutdown timed out')), 3000);
        }),
      ]);
      expect(closed).toBe(true);
    } finally {
      clearTimeout(timer);
      if (!closed) service.app.server.closeAllConnections();
    }
  });
  it('logs idle pool errors without throwing', async () => {
    await setup();
    expect(() => pools.ingest.emit('error', new Error('ingest failure'))).not.toThrow();
    expect(() => pools.management.emit('error', new Error('management failure'))).not.toThrow();
    expect(lines.filter((line) => line.includes('"level":50'))).toHaveLength(2);
  });
  it('rejects missing webhook secrets', async () => {
    const cfg = config();
    delete cfg.webhook.metaAppSecret;
    await expect(
      buildApi({ config: cfg, pools, clock: new FakeClock(T0), log: logger() }),
    ).rejects.toThrow('META_APP_SECRET');
  });
});
