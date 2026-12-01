import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { withTx } from '#db/connection';
import { createOnDeadRegistry } from '#jobs/dead';
import { enqueue } from '#jobs/enqueue';
import { complete } from '#jobs/results';
import { startTestDatabase, type TestDatabase } from '../support/postgres.ts';
import { createQueueDriver } from '../support/queue-driver.ts';

let database: TestDatabase;
const start = new Date('2026-01-01T00:00:00Z');
beforeAll(async () => {
  database = await startTestDatabase();
});
afterAll(async () => {
  await database?.stop();
});
beforeEach(async () => {
  await database.reset();
});

describe('queue driver activation', () => {
  it('commits activation before invoking the handler', async () => {
    await withTx(database.db, (tx) =>
      enqueue(tx, {
        kind: 'subscription_check',
        body: { accountId: 'account' },
        dedupeKey: 'check',
        accountId: null,
        runAt: start,
        now: start,
        envelope: {},
      }),
    );
    const seen: number[] = [];
    const driver = createQueueDriver({
      db: database.db,
      clock: { now: () => start },
      hooks: createOnDeadRegistry(),
      handlers: {
        subscription_check: async ({ job }) => {
          const row = await database.sql
            .selectFrom('jobs')
            .select(['attempt_started', 'attempts'])
            .where('id', '=', job.id)
            .executeTakeFirstOrThrow();
          expect(row.attempt_started).toBe(true);
          seen.push(job.attempts, row.attempts);
          await withTx(database.db, (tx) => complete(tx, job, start));
        },
      },
    });
    const results = await driver.drain();
    expect(results).toHaveLength(1);
    expect(results[0]?.kind).toBe('subscription_check');
    expect(results[0]?.outcome).toBe('done');
    expect(seen).toEqual([1, 1]);
  });
  it('does not invoke a handler after activation loses its lease', async () => {
    const id = randomUUID();
    await withTx(database.db, (tx) =>
      enqueue(tx, {
        kind: 'subscription_check',
        body: { accountId: 'account' },
        dedupeKey: id,
        accountId: null,
        runAt: start,
        now: start,
        envelope: {},
      }),
    );
    let reads = 0;
    let called = false;
    const driver = createQueueDriver({
      db: database.db,
      clock: { now: () => new Date(start.getTime() + (reads++ === 0 ? 0 : 600_000)) },
      hooks: createOnDeadRegistry(),
      handlers: {
        subscription_check: async () => {
          called = true;
        },
      },
    });
    const result = await driver.drain({ maxJobs: 1 });
    expect(result[0]?.outcome).toBe('running');
    expect(called).toBe(false);
    expect(
      (await database.sql.selectFrom('jobs').select('attempts').executeTakeFirstOrThrow()).attempts,
    ).toBe(0);
  });
  it('runKind leaves unrelated expired leases and malformed exhausted jobs untouched', async () => {
    await withTx(database.db, async (tx) => {
      await enqueue(tx, {
        kind: 'subscription_check',
        body: { accountId: 'account' },
        dedupeKey: 'target',
        accountId: null,
        runAt: start,
        now: start,
        envelope: {},
      });
      await enqueue(tx, {
        kind: 'retention_sweep',
        body: { day: '2026-01-01' },
        dedupeKey: 'expired',
        accountId: null,
        runAt: start,
        now: start,
        envelope: {},
      });
      await enqueue(tx, {
        kind: 'process_inbox',
        body: { inboxEventId: randomUUID() },
        dedupeKey: 'malformed',
        accountId: null,
        runAt: start,
        now: start,
        envelope: {},
      });
    });
    await database.sql
      .updateTable('jobs')
      .set({
        status: 'running',
        lease_token: randomUUID(),
        lease_until: new Date(start.getTime() - 1),
        attempts: 1,
        attempt_started: true,
      })
      .where('dedupe_key', '=', 'expired')
      .execute();
    await database.sql
      .updateTable('jobs')
      .set({ payload: { invalid: true }, attempts: 10 })
      .where('dedupe_key', '=', 'malformed')
      .execute();
    const before = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', 'in', ['expired', 'malformed'])
      .orderBy('dedupe_key')
      .execute();
    const driver = createQueueDriver({
      db: database.db,
      clock: { now: () => start },
      hooks: createOnDeadRegistry(),
      handlers: {
        subscription_check: async ({ job }) => {
          await withTx(database.db, (tx) => complete(tx, job, start));
        },
      },
    });
    expect(await driver.runKind('subscription_check')).toBe(1);
    const after = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', 'in', ['expired', 'malformed'])
      .orderBy('dedupe_key')
      .execute();
    expect(after).toEqual(before);
  });
});
