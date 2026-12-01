// Build a real-handler test harness; seed automations, ingest webhooks, and drive due jobs deterministically.
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import pino from 'pino';
import { loadConfig } from '#app/config';
import { createJobHandlers, registerAllOnDead } from '#app/handlers';
import { upsertAccountOnPublish } from '#db/accounts';
import { createAutomation } from '#db/automations';
import { withTx } from '#db/connection';
import { decodeWebhook } from '#ingest/decode';
import { ingest } from '#jobs/ingest';
import type { JobKind } from '#jobs/kinds';
import type { JobHandler } from '#jobs/runner';
import type { PlatformGateway } from '#platform/port/gateway';
import { createFakePlatform, type FakeEcho } from '#platform/fake/fake-platform';
import { FakeClock } from '../support/fake-clock.ts';
import type { TestDatabase } from '../support/postgres.ts';
import { createQueueDriver } from '../support/queue-driver.ts';
import { commentWebhook, dmWebhook, echoWebhook, type MetaWebhook } from '../support/webhooks.ts';

export function createCorrelationHarness(
  database: TestDatabase,
  wrapGateway?: (gateway: PlatformGateway) => PlatformGateway,
  wrapHandlers?: (
    handlers: Partial<Record<JobKind, JobHandler>>,
  ) => Partial<Record<JobKind, JobHandler>>,
): {
  clock: FakeClock;
  fake: ReturnType<typeof createFakePlatform>;
  driver: ReturnType<typeof createQueueDriver>;
  seed(fixture?: string): Promise<void>;
  post(body: MetaWebhook): Promise<number>;
  comment(commentId: string, fromId?: string, postId?: string, text?: string): Promise<number>;
  dm(mid: string, senderId: string, text: string): Promise<number>;
  ingestEchoes(): Promise<void>;
} {
  const clock = new FakeClock(new Date('2026-01-01T00:00:00Z'));
  const log = pino({ enabled: false });
  const config = loadConfig({ DATABASE_URL: database.url, PLATFORM_ADAPTER: 'fake' }, 'worker');
  const fake = createFakePlatform({ clock });
  const hooks = registerAllOnDead({ log, config, clock });
  const handlers = createJobHandlers({
    db: database.db,
    clock,
    log,
    gateway: wrapGateway?.(fake.gateway) ?? fake.gateway,
    config,
    hooks,
  });
  const driver = createQueueDriver({
    db: database.db,
    clock,
    handlers: wrapHandlers?.(handlers) ?? handlers,
    hooks,
    log,
  });
  const echoes: FakeEcho[] = [];
  fake.onEcho((echo) => echoes.push(echo));
  async function seed(fixture = 'reference-flow.json'): Promise<void> {
    const definition: unknown = JSON.parse(
      readFileSync(new URL(`../fixtures/definitions/${fixture}`, import.meta.url), 'utf8'),
    );
    await withTx(database.db, async (tx) => {
      await upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: 'account',
        now: clock.now(),
        buckets: config.buckets,
      });
      await createAutomation(tx, {
        id: randomUUID(),
        versionId: randomUUID(),
        accountId: 'account',
        name: fixture,
        definition,
        now: clock.now(),
      });
    });
  }
  async function post(body: MetaWebhook): Promise<number> {
    const { events } = decodeWebhook(body, { receivedAt: clock.now(), newId: randomUUID });
    return (await withTx(database.db, (tx) => ingest(tx, events))).inserted;
  }
  async function comment(
    commentId: string,
    fromId = 'person',
    postId = 'post',
    text = 'pricing',
  ): Promise<number> {
    fake.comments.add({ id: commentId, authorId: fromId, text, timestamp: clock.now() });
    return post(
      commentWebhook({
        accountId: 'account',
        commentId,
        postId,
        fromId,
        text,
        timeSec: Math.floor(clock.now().getTime() / 1000),
      }),
    );
  }
  async function dm(mid: string, senderId: string, text: string): Promise<number> {
    return post(
      dmWebhook({ accountId: 'account', senderId, mid, text, timestampMs: clock.now().getTime() }),
    );
  }
  async function ingestEchoes(): Promise<void> {
    while (echoes.length > 0) {
      const echo = echoes.shift();
      if (echo !== undefined)
        await post(
          echoWebhook({
            accountId: echo.accountId,
            recipientId: echo.recipientIgsid,
            mid: echo.mid,
            text: echo.text,
            timestampMs: echo.sentAt.getTime(),
          }),
        );
    }
  }
  return { clock, fake, driver, seed, post, comment, dm, ingestEchoes };
}
