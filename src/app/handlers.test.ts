import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { Writable } from 'node:stream';
import pino from 'pino';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from '#db/automations';
import { insertRun } from '#db/runs';
import { PostCommit } from '#shared/post-commit';
import { fail } from '#jobs/results';
import { withTx } from '#db/connection';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { enqueue } from '#jobs/enqueue';
import { JOB_KIND_VALUES } from '#db/enums';
import { SEND_KINDS } from '#jobs/kinds';
import { createFakePlatform } from '#platform/fake/fake-platform';
import { loadConfig } from './config.ts';
import { createJobHandlers, registerAllOnDead } from './handlers.ts';

let database: TestDatabase;
beforeAll(async () => {
  database = await startTestDatabase();
});
afterAll(async () => {
  await database?.stop();
});

describe('worker job composition', () => {
  it('maps every job kind and registers send dead hooks once', () => {
    const clock = new FakeClock(new Date('2026-01-01T00:00:00Z'));
    const log = pino({ enabled: false });
    const config = loadConfig({ DATABASE_URL: database.url, PLATFORM_ADAPTER: 'fake' }, 'worker');
    const gateway = createFakePlatform({ clock }).gateway;
    expect(
      Object.keys(
        createJobHandlers({ hooks: testDeadHooks, db: database.db, clock, log, gateway, config }),
      ).sort(),
    ).toEqual([...JOB_KIND_VALUES].sort());
    expect([...registerAllOnDead({ log, config, clock }).keys()]).toEqual(SEND_KINDS);
    expect([...registerAllOnDead({ log, config, clock }).keys()]).toEqual(SEND_KINDS);
  });
  it('completes unbuilt maintenance jobs without calling the platform', async () => {
    const clock = new FakeClock(new Date('2026-01-01T00:00:00Z'));
    const log = pino({ enabled: false });
    const config = loadConfig({ DATABASE_URL: database.url, PLATFORM_ADAPTER: 'fake' }, 'worker');
    const fake = createFakePlatform({ clock });
    const handlers = createJobHandlers({
      hooks: testDeadHooks,
      db: database.db,
      clock,
      log,
      gateway: fake.gateway,
      config,
    });
    await withTx(database.db, async (tx) => {
      await enqueue(tx, {
        kind: 'retention_sweep',
        body: { day: '2026-01-01' },
        dedupeKey: 'sweep',
        accountId: null,
        envelope: {},
        runAt: clock.now(),
        now: clock.now(),
      });
      await enqueue(tx, {
        kind: 'subscription_check',
        body: { accountId: 'account' },
        dedupeKey: 'subscription',
        accountId: 'account',
        envelope: { accountId: 'account' },
        runAt: clock.now(),
        now: clock.now(),
      });
    });
    const jobs = await claim(database.db, {
      hooks: testDeadHooks,
      now: clock.now(),
      limit: 2,
      leaseMs: 60000,
      log,
    });
    expect(jobs).toHaveLength(2);
    const signal = new AbortController().signal;
    for (const job of jobs) {
      const result = await withTx(database.db, (tx) => activate(tx, job, clock, signal));
      if (result.status !== 'activated') throw new Error('activation failed');
      const handler = handlers[job.kind as keyof typeof handlers];
      if (handler === undefined) throw new Error('handler missing');
      await handler({
        job: { ...job, attempts: result.attempts },
        body: job.body,
        clock,
        log,
        signal,
      });
    }
    expect(
      (await database.sql.selectFrom('jobs').select('status').execute()).map((job) => job.status),
    ).toEqual(['done', 'done']);
    expect(fake.calls).toEqual([]);
  });
  it('settles a dead execute step without a send attempt', async () => {
    const clock = new FakeClock(new Date('2026-01-01T00:00:00Z'));
    const lines: string[] = [];
    const log = pino(
      {},
      new Writable({
        write(chunk: Buffer, _encoding, done) {
          lines.push(chunk.toString());
          done();
        },
      }),
    );
    const config = loadConfig({ DATABASE_URL: database.url, PLATFORM_ADAPTER: 'fake' }, 'worker');
    const otherLines: string[] = [];
    const otherLog = pino(
      {},
      new Writable({
        write(chunk: Buffer, _encoding, done) {
          otherLines.push(chunk.toString());
          done();
        },
      }),
    );
    registerAllOnDead({ log: otherLog, config, clock });
    const hooks = registerAllOnDead({ log, config, clock });
    const automationId = randomUUID(),
      versionId = randomUUID(),
      runId = randomUUID();
    const now = clock.now();
    await withTx(database.db, async (tx) => {
      await createAutomation(tx, {
        id: automationId,
        versionId,
        accountId: 'acct',
        name: 'test',
        definition: {
          schemaVersion: 1,
          steps: [{ id: 'send', type: 'send_message', text: 'link' }],
        },
        now,
      });
      await insertRun(tx, {
        id: runId,
        automationId,
        automationVersionId: versionId,
        platform: 'instagram',
        accountId: 'acct',
        triggerCommentId: 'comment',
        triggerParentCommentId: null,
        postId: 'post',
        contactIgsid: 'person',
        triggerAuthorId: 'person',
        triggerCommentAt: now,
        triggerKey: 'trigger',
        onceKey: null,
        now,
      });
      await enqueue(tx, {
        kind: 'execute_step',
        body: { runId, cursorSeq: 0 },
        dedupeKey: `step:${runId}:0`,
        accountId: 'acct',
        envelope: { runId, accountId: 'acct' },
        runAt: now,
        now,
      });
    });
    await database.sql
      .updateTable('jobs')
      .set({ attempts: 4 })
      .where('dedupe_key', '=', `step:${runId}:0`)
      .execute();
    const [job] = await claim(database.db, { hooks, now, limit: 1, leaseMs: 60000, log });
    if (job === undefined) throw new Error('expected job');
    const activation = await withTx(database.db, (tx) =>
      activate(tx, job, clock, new AbortController().signal),
    );
    if (activation.status !== 'activated') throw new Error('activation failed');
    await withTx(database.db, (tx) =>
      fail(tx, job, { message: 'failed' }, { hooks, now, post: new PostCommit() }),
    );
    expect(lines.some((line) => line.includes('send job reached dead'))).toBe(true);
    expect(otherLines.some((line) => line.includes('send job reached dead'))).toBe(false);
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
  });
});
