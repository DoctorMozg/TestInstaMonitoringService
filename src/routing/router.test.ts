import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { withTx } from '#db/connection';
import { getInboxEvent } from '#db/inbox-events';
import { decodeWebhook } from '#ingest/decode';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { ingest } from '#jobs/ingest';
import type { JobContext } from '#jobs/runner';
import { createProcessInboxHandler } from './router.ts';

const NOW = new Date('2026-01-01T00:00:00Z');
const log = pino({ enabled: false });
let db: TestDatabase;
let clock: FakeClock;

beforeAll(async () => {
  db = await startTestDatabase();
});
afterAll(async () => {
  await (db as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await db.reset();
  clock = new FakeClock(NOW);
});

async function event(): Promise<{ eventId: string; context: JobContext }> {
  const eventId = randomUUID();
  await withTx(db.db, (tx) =>
    ingest(tx, [
      {
        id: eventId,
        jobId: randomUUID(),
        platform: 'instagram',
        accountId: null,
        eventKind: 'other',
        externalId: randomUUID(),
        eventAt: NOW,
        receivedAt: NOW,
        senderId: null,
        payload: { entry: {}, item: null },
        decodeError: 'invalid',
      },
    ]),
  );
  const [job] = await claim(db.db, {
    hooks: testDeadHooks,
    now: NOW,
    limit: 1,
    leaseMs: 60_000,
    log,
  });
  if (!job) throw new Error('expected claimed job');
  const signal = new AbortController().signal;
  const activated = await withTx(db.db, (tx) => activate(tx, job, clock, signal));
  if (activated.status !== 'activated') throw new Error('expected activated job');
  return {
    eventId,
    context: { job: { ...job, attempts: activated.attempts }, body: job.body, clock, log, signal },
  };
}

function handler() {
  return createProcessInboxHandler({
    hooks: testDeadHooks,
    db: db.db,
    clock,
    log,
    config: { skewMs: 5000, queueCap: 3, promotion: { skewMs: 5000, quietMs: 30000 } },
  });
}

describe('inbox dispatcher', () => {
  it.each(['echo', 'edit', 'comment'] as const)(
    'routes a decoded %s through its own branch',
    async (kind) => {
      const body: unknown = JSON.parse(
        readFileSync(
          new URL(`../../tests/fixtures/webhooks/${kind}.json`, import.meta.url),
          'utf8',
        ),
      );
      const { events } = decodeWebhook(body, { receivedAt: NOW, newId: randomUUID });
      const event = events[0];
      if (!event) throw new Error('expected decoded event');
      expect(event.eventKind).toBe(kind === 'edit' ? 'message_edit' : kind);
      await withTx(db.db, (tx) => ingest(tx, events));
      const [job] = await claim(db.db, {
        hooks: testDeadHooks,
        now: NOW,
        limit: 1,
        leaseMs: 60_000,
        log,
      });
      if (!job) throw new Error('expected claimed job');
      const signal = new AbortController().signal;
      const activated = await withTx(db.db, (tx) => activate(tx, job, clock, signal));
      if (activated.status !== 'activated') throw new Error('expected activated job');
      await handler()({
        job: { ...job, attempts: activated.attempts },
        body: job.body,
        clock,
        log,
        signal,
      });
      const stored = await withTx(db.db, (tx) => getInboxEvent(tx, event.id));
      expect(stored?.routedAt).toEqual(NOW);
      expect(stored?.routingOutcome).toBe(kind === 'comment' ? 'no_match' : null);
      expect(await db.sql.selectFrom('outbound_echoes').select('id').execute()).toHaveLength(
        kind === 'echo' ? 1 : 0,
      );
      expect(await db.sql.selectFrom('contacts').select('id').execute()).toHaveLength(0);
      expect(await db.sql.selectFrom('waits').select('id').execute()).toHaveLength(0);
    },
  );

  it('marks fallback events routed while completing their job', async () => {
    const { eventId, context } = await event();
    await handler()(context);
    const row = await withTx(db.db, (tx) => getInboxEvent(tx, eventId));
    expect(row?.routingOutcome).toBeNull();
    expect(row?.routedAt).toEqual(NOW);
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('id', '=', context.job.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('done');
  });
  it('does not route when its lease token is stale', async () => {
    const { eventId, context } = await event();
    await handler()({ ...context, job: { ...context.job, leaseToken: randomUUID() } });
    const row = await withTx(db.db, (tx) => getInboxEvent(tx, eventId));
    expect(row?.routedAt).toBeNull();
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('id', '=', context.job.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('running');
  });
});
