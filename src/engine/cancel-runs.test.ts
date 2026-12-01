import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { lockUserKey } from '#db/locks';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from '#db/automations';
import { upsertAccountOnPublish } from '#db/accounts';
import { getRun } from '#db/runs';
import * as runs from '#db/runs';
import { openOrQueueWait } from '#waits/open-wait';
import { closeWait } from '#waits/closer';
import { PostCommit } from '#shared/post-commit';
import { metrics } from '#shared/metrics';
import { createSendPromptHandler } from './handlers/send-prompt.ts';
import { readFileSync } from 'node:fs';
import { withTx } from '#db/connection';
import { insertRun } from '#db/runs';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { enqueue } from '#jobs/enqueue';
import { cancelKey } from '#jobs/kinds';
import { createFakePlatform, type FakePlatform } from '#platform/fake/fake-platform';
import type { SendDeps } from './send.ts';
import { createCancelRunsHandler } from './cancel-runs.ts';

const initial = new Date('2026-01-01T00:00:00Z');
const clock = new FakeClock(initial);
const log = pino({ enabled: false });
const signal = new AbortController().signal;
let db: TestDatabase;
let versionId: string;
let automationId: string;
let deps: SendDeps;
let fake: FakePlatform;

beforeAll(async () => {
  db = await startTestDatabase();
});
afterAll(async () => {
  await (db as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await db.reset();
  clock.set(initial);
  versionId = randomUUID();
  automationId = randomUUID();
  fake = createFakePlatform({ clock });
  deps = {
    hooks: testDeadHooks,
    db: db.db,
    clock,
    log,
    gateway: fake.gateway,
    config: {
      skewMs: 5000,
      buckets: { prCapacity: 10, prRefillPerHour: 10, sendCapacity: 10, sendRefillPerSecond: 1 },
      adapterTimeoutMs: 1000,
      defaultThrottlePauseMs: 60000,
      abuse1996PauseMs: 900000,
      halfRateMs: 86400000,
      usagePauseThreshold: 90,
      inactiveRescheduleMs: 60000,
      ambiguousDmDelayMs: 60000,
      ambiguousReplyDelayMs: 30000,
      alreadyRepliedPattern: /already replied/,
      promotion: { quietMs: 30000, skewMs: 5000 },
      queueCap: 3,
    },
  };
  await withTx(db.db, (tx) =>
    createAutomation(tx, {
      id: automationId,
      versionId,
      accountId: 'acct',
      name: 'test',
      definition: { schemaVersion: 1, steps: [] },
      now: initial,
    }),
  );
});

async function addRun(
  author: string,
  createdAt: Date,
  onceKey: string | null = null,
): Promise<string> {
  const id = randomUUID();
  await withTx(db.db, (tx) =>
    insertRun(tx, {
      id,
      automationId,
      automationVersionId: versionId,
      platform: 'instagram',
      accountId: 'acct',
      triggerCommentId: `comment-${id}`,
      triggerParentCommentId: null,
      postId: 'post',
      contactIgsid: author,
      triggerAuthorId: author,
      triggerCommentAt: createdAt,
      triggerKey: `trigger-${id}`,
      onceKey,
      now: createdAt,
    }),
  );
  return id;
}

async function enqueueCancel(requestedAt: Date): Promise<string> {
  const requestId = randomUUID();
  const key = cancelKey(versionId, requestId);
  await withTx(db.db, (tx) =>
    enqueue(tx, {
      kind: 'cancel_runs',
      body: { automationVersionId: versionId, requestId, requestedAt: requestedAt.toISOString() },
      dedupeKey: key,
      accountId: 'acct',
      envelope: { accountId: 'acct' },
      now: clock.now(),
      runAt: clock.now(),
    }),
  );
  return key;
}

async function runPass(): Promise<void> {
  const [job] = await claim(db.db, {
    hooks: testDeadHooks,
    now: clock.now(),
    limit: 1,
    leaseMs: 60000,
    log,
  });
  if (job === undefined) throw new Error('expected cancel job');
  const activated = await withTx(db.db, (tx) => activate(tx, job, clock, signal));
  if (activated.status !== 'activated') throw new Error('expected activation');
  await createCancelRunsHandler(deps)({
    job: { ...job, attempts: activated.attempts },
    body: job.body,
    clock,
    log,
    signal,
  });
}

describe('ADR-0003 disable with cancel in-flight', () => {
  it('cancels older runs without releasing their once key and leaves newer runs untouched', async () => {
    const old = await addRun('old', initial, 'once:old');
    const cutoff = new Date(initial.getTime() + 1000);
    const key = await enqueueCancel(cutoff);
    const fresh = await addRun('new', cutoff);
    await runPass();
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason', 'once_key'])
        .where('id', '=', old)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'cancelled', end_reason: 'cancelled', once_key: 'once:old' });
    expect(
      (
        await db.sql
          .selectFrom('runs')
          .select('status')
          .where('id', '=', fresh)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('active');
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('dedupe_key', '=', key)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('done');
  });
  it('cancels 250 live runs across three claims of the same job', async () => {
    for (let index = 0; index < 250; index++) await addRun(`person-${String(index)}`, initial);
    const key = await enqueueCancel(new Date(initial.getTime() + 1000));
    for (let pass = 0; pass < 3; pass++) {
      await runPass();
      const job = await db.sql
        .selectFrom('jobs')
        .select(['status', 'attempts'])
        .where('dedupe_key', '=', key)
        .executeTakeFirstOrThrow();
      expect(job.status).toBe(pass === 2 ? 'done' : 'queued');
      expect(job.attempts).toBe(pass === 2 ? 1 : 0);
    }
    const rows = await db.sql.selectFrom('runs').select('status').execute();
    expect(rows).toHaveLength(250);
    expect(rows.every((row) => row.status === 'cancelled')).toBe(true);
    expect(
      await db.sql.selectFrom('jobs').select('id').where('dedupe_key', '=', key).execute(),
    ).toHaveLength(1);
  }, 60000);

  it('cancels the open wait and promotes the next automation prompt', async () => {
    const runA = await addRun('person', initial);
    const automationB = randomUUID();
    const versionB = randomUUID();
    const runB = randomUUID();
    const definition: unknown = JSON.parse(
      readFileSync(
        new URL('../../tests/fixtures/definitions/reference-flow.json', import.meta.url),
        'utf8',
      ),
    );
    await withTx(db.db, async (tx) => {
      await createAutomation(tx, {
        id: automationB,
        versionId: versionB,
        accountId: 'acct',
        name: 'other',
        definition,
        now: initial,
      });
      await insertRun(tx, {
        id: runB,
        automationId: automationB,
        automationVersionId: versionB,
        platform: 'instagram',
        accountId: 'acct',
        triggerCommentId: 'comment-b',
        triggerParentCommentId: null,
        postId: 'post',
        contactIgsid: 'person',
        triggerAuthorId: 'person',
        triggerCommentAt: initial,
        triggerKey: 'trigger-b',
        onceKey: null,
        now: initial,
      });
      await upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: 'acct',
        now: initial,
        buckets: deps.config.buckets,
      });
      const first = await getRun(tx, runA);
      const second = await getRun(tx, runB);
      if (first === null || second === null) throw new Error('missing run');
      expect(
        (
          await openOrQueueWait(tx, {
            run: first,
            stepId: 'ask',
            promptKind: 'private_reply',
            now: initial,
            queueCap: 3,
            post: new PostCommit(),
            log,
          })
        ).outcome,
      ).toBe('opened');
      expect(
        (
          await openOrQueueWait(tx, {
            run: second,
            stepId: 'ask',
            promptKind: 'private_reply',
            now: initial,
            queueCap: 3,
            post: new PostCommit(),
            log,
          })
        ).outcome,
      ).toBe('queued');
    });
    await db.sql.updateTable('runs').set({ cursor: 1 }).where('id', '=', runB).execute();
    await db.sql
      .updateTable('jobs')
      .set({ run_at: new Date(initial.getTime() + 60000) })
      .where('kind', '=', 'send_prompt')
      .execute();
    await enqueueCancel(new Date(initial.getTime() + 1000));
    await runPass();
    expect(
      (
        await db.sql
          .selectFrom('runs')
          .select('status')
          .where('id', '=', runA)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('cancelled');
    const wait = await db.sql
      .selectFrom('waits')
      .select(['id', 'status'])
      .where('run_id', '=', runB)
      .executeTakeFirstOrThrow();
    expect(wait.status).toBe('open');
    fake.comments.add({ id: 'comment-b', authorId: 'person', text: 'pricing', timestamp: initial });
    clock.advance(30000);
    const [prompt] = await claim(db.db, {
      hooks: testDeadHooks,
      now: clock.now(),
      limit: 1,
      leaseMs: 60000,
      log,
    });
    if (prompt === undefined) throw new Error('expected promoted prompt');
    const activation = await withTx(db.db, (tx) => activate(tx, prompt, clock, signal));
    if (activation.status !== 'activated') throw new Error('expected activation');
    await createSendPromptHandler(deps)({
      job: { ...prompt, attempts: activation.attempts },
      body: prompt.body,
      clock,
      log,
      signal,
    });
    expect(fake.calls.filter((call) => call.method === 'sendPrivateReply')).toHaveLength(1);
    clock.advance(30000);
    const [oldPrompt] = await claim(db.db, {
      hooks: testDeadHooks,
      now: clock.now(),
      limit: 1,
      leaseMs: 60000,
      log,
    });
    if (oldPrompt === undefined) throw new Error('expected cancelled run prompt');
    const oldActivation = await withTx(db.db, (tx) => activate(tx, oldPrompt, clock, signal));
    if (oldActivation.status !== 'activated') throw new Error('expected activation');
    await createSendPromptHandler(deps)({
      job: { ...oldPrompt, attempts: oldActivation.attempts },
      body: oldPrompt.body,
      clock,
      log,
      signal,
    });
    expect(fake.calls.filter((call) => call.method === 'sendPrivateReply')).toHaveLength(1);
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('id', '=', oldPrompt.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('done');
    expect(
      (
        await db.sql
          .selectFrom('runs')
          .select('status')
          .where('id', '=', runB)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('active');
  });

  it('cancels same-version queued waits beyond the page before promotion', async () => {
    const first = await addRun('shared', initial);
    for (let index = 0; index < 99; index++)
      await addRun(`other-${String(index)}`, new Date(initial.getTime() + 1000));
    const second = await addRun('shared', new Date(initial.getTime() + 2000));
    await withTx(db.db, async (tx) => {
      const firstRun = await getRun(tx, first);
      const secondRun = await getRun(tx, second);
      if (firstRun === null || secondRun === null) throw new Error('missing runs');
      expect(
        (
          await openOrQueueWait(tx, {
            run: firstRun,
            stepId: 'ask',
            promptKind: 'private_reply',
            now: initial,
            queueCap: 3,
            post: new PostCommit(),
            log,
          })
        ).outcome,
      ).toBe('opened');
      expect(
        (
          await openOrQueueWait(tx, {
            run: secondRun,
            stepId: 'ask',
            promptKind: 'private_reply',
            now: initial,
            queueCap: 3,
            post: new PostCommit(),
            log,
          })
        ).outcome,
      ).toBe('queued');
    });
    await db.sql.deleteFrom('jobs').where('kind', '=', 'send_prompt').execute();
    const key = await enqueueCancel(new Date(initial.getTime() + 3000));
    await runPass();
    const waits = await db.sql
      .selectFrom('waits')
      .select('status')
      .where('run_id', 'in', [first, second])
      .execute();
    expect(waits.map((wait) => wait.status).toSorted()).toEqual(['cancelled', 'queued']);
    expect(
      await db.sql.selectFrom('jobs').select('id').where('kind', '=', 'send_prompt').execute(),
    ).toHaveLength(0);
    const live = await db.sql
      .selectFrom('runs')
      .select('id')
      .where('status', '=', 'active')
      .execute();
    expect(live).toHaveLength(1);
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('dedupe_key', '=', key)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('queued');
    await runPass();
    expect(
      await db.sql
        .selectFrom('waits')
        .select('id')
        .where('run_id', 'in', [first, second])
        .where('status', '=', 'cancelled')
        .execute(),
    ).toHaveLength(2);
    expect(
      await db.sql.selectFrom('runs').select('id').where('status', '=', 'active').execute(),
    ).toHaveLength(0);
  }, 60000);

  it('fails a pass that cancels nothing while live runs remain', async () => {
    await addRun('person', initial);
    const key = await enqueueCancel(new Date(initial.getTime() + 1000));
    const end = vi.spyOn(runs, 'endRun').mockResolvedValue(null);
    try {
      await runPass();
    } finally {
      end.mockRestore();
    }
    const job = await db.sql
      .selectFrom('jobs')
      .select(['status', 'attempts', 'last_error'])
      .where('dedupe_key', '=', key)
      .executeTakeFirstOrThrow();
    expect(job).toMatchObject({
      status: 'queued',
      attempts: 1,
      last_error: 'cancel_runs: pass made no progress',
    });
  });
  it('locks the author key before cancelling a run that opens a wait concurrently', async () => {
    const id = await addRun('person', initial);
    await enqueueCancel(new Date(initial.getTime() + 1000));
    let ready: () => void = () => {
      throw new Error('ready not initialized');
    };
    let release: () => void = () => {
      throw new Error('release not initialized');
    };
    const locked = new Promise<void>((resolve) => {
      ready = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const opening = withTx(db.db, async (tx) => {
      await lockUserKey(tx, { platform: 'instagram', accountId: 'acct', igsid: 'person' });
      const run = await getRun(tx, id);
      if (run === null) throw new Error('missing run');
      ready();
      await gate;
      const opened = await openOrQueueWait(tx, {
        run,
        stepId: 'ask',
        promptKind: 'private_reply',
        now: initial,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
      expect(opened.outcome).toBe('run_moved');
    });
    await locked;
    const cancelling = runPass();
    try {
      const timeout = AbortSignal.timeout(5000);
      for (;;) {
        const result = await sql<{
          waiting: boolean;
        }>`select exists(select 1 from pg_locks where locktype = 'advisory' and not granted) as waiting`.execute(
          db.sql,
        );
        if (result.rows[0]?.waiting === true) break;
        if (timeout.aborted) throw new Error('cancellation did not wait for author key');
        await delay(10);
      }
    } finally {
      release();
    }
    await Promise.all([opening, cancelling]);
    expect(
      (
        await db.sql
          .selectFrom('runs')
          .select('status')
          .where('id', '=', id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('cancelled');
    expect(
      await db.sql.selectFrom('waits').select('id').where('run_id', '=', id).execute(),
    ).toEqual([]);
  }, 15000);
  it('makes bounded progress through more than 100 waits on one key', async () => {
    const ids: string[] = [];
    for (let index = 0; index < 102; index++)
      ids.push(await addRun('shared', index === 0 ? new Date(initial.getTime() + 500) : initial));
    await withTx(db.db, async (tx) => {
      for (const [index, id] of ids.entries()) {
        const run = await getRun(tx, id);
        if (run === null) throw new Error('missing run');
        const result = await openOrQueueWait(tx, {
          run,
          stepId: 'ask',
          promptKind: 'private_reply',
          now: initial,
          queueCap: 150,
          post: new PostCommit(),
          log,
        });
        expect(result.outcome).toBe(index === 0 ? 'opened' : 'queued');
      }
    });
    await db.sql
      .updateTable('jobs')
      .set({ run_at: new Date(initial.getTime() + 86400000) })
      .where('kind', '=', 'send_prompt')
      .execute();
    const key = await enqueueCancel(new Date(initial.getTime() + 1000));
    await runPass();
    const live = await db.sql
      .selectFrom('runs')
      .select('id')
      .where('status', '=', 'active')
      .execute();
    expect(live).toHaveLength(2);
    const open = await db.sql
      .selectFrom('waits')
      .select(['id', 'run_id'])
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    expect(open.run_id).toBe(ids[0]);
    expect(
      await db.sql.selectFrom('jobs').select('id').where('kind', '=', 'send_prompt').execute(),
    ).toHaveLength(1);
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('dedupe_key', '=', key)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('queued');
    await withTx(db.db, (tx) =>
      closeWait(tx, {
        waitId: open.id,
        to: 'timed_out',
        endReason: 'timed_out',
        runEffect: { kind: 'end' },
        now: clock.now(),
        clock,
        promotion: deps.config.promotion,
        post: new PostCommit(),
        log,
      }),
    );
    expect(
      await db.sql.selectFrom('waits').select('id').where('status', '=', 'open').execute(),
    ).toHaveLength(0);
    expect(
      await db.sql.selectFrom('jobs').select('id').where('kind', '=', 'send_prompt').execute(),
    ).toHaveLength(1);
    await runPass();
    expect(
      await db.sql.selectFrom('runs').select('id').where('status', '=', 'active').execute(),
    ).toHaveLength(0);
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('dedupe_key', '=', key)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('done');
    expect(
      await db.sql.selectFrom('jobs').select('id').where('kind', '=', 'send_prompt').execute(),
    ).toHaveLength(1);
  }, 60000);

  it('rolls back cancellation when the lease expires while waiting for the user key', async () => {
    const id = await addRun('person', initial);
    await withTx(db.db, async (tx) => {
      const run = await getRun(tx, id);
      if (run === null) throw new Error('missing run');
      await openOrQueueWait(tx, {
        run,
        stepId: 'ask',
        promptKind: 'private_reply',
        now: initial,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
    });
    await db.sql
      .updateTable('jobs')
      .set({ run_at: new Date(initial.getTime() + 86400000) })
      .where('kind', '=', 'send_prompt')
      .execute();
    const key = await enqueueCancel(new Date(initial.getTime() + 1000));
    const beforeMetrics = await metrics.jobsDeadTotal.get();
    const info = vi.spyOn(log, 'info');
    let ready: () => void = () => {
      throw new Error('ready not initialized');
    };
    let release: () => void = () => {
      throw new Error('release not initialized');
    };
    const locked = new Promise<void>((resolve) => {
      ready = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const holder = withTx(db.db, async (tx) => {
      await lockUserKey(tx, { platform: 'instagram', accountId: 'acct', igsid: 'person' });
      ready();
      await gate;
    });
    await locked;
    const cancelling = runPass();
    try {
      const timeout = AbortSignal.timeout(5000);
      for (;;) {
        const result = await sql<{
          waiting: boolean;
        }>`select exists(select 1 from pg_locks where locktype = 'advisory' and not granted) as waiting`.execute(
          db.sql,
        );
        if (result.rows[0]?.waiting === true) break;
        if (timeout.aborted) throw new Error('cancellation did not wait for user key');
        await delay(10);
      }
      clock.advance(61000);
    } finally {
      release();
    }
    try {
      await Promise.all([holder, cancelling]);
      expect(
        (
          await db.sql
            .selectFrom('runs')
            .select('status')
            .where('id', '=', id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('active');
      expect(
        (
          await db.sql
            .selectFrom('waits')
            .select('status')
            .where('run_id', '=', id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('open');
      expect(
        (
          await db.sql
            .selectFrom('jobs')
            .select('status')
            .where('dedupe_key', '=', key)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('running');
      expect(await metrics.jobsDeadTotal.get()).toEqual(beforeMetrics);
      expect(info.mock.calls.some((call) => call[1] === 'wait closed')).toBe(false);
    } finally {
      info.mockRestore();
    }
  }, 15000);
});
