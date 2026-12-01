import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../../tests/support/postgres.ts';
import { upsertAccountOnPublish } from '#db/accounts';
import { createAutomation, publishVersion } from '#db/automations';
import * as automationRepo from '#db/automations';
import { upsertInboundContact } from '#db/contacts';
import { STEP_TYPES } from '#automations/steps';
import { assertSameStepKeys } from '../registry.ts';
import { ENGINE_EXECUTORS } from '../executors/index.ts';
import { closeWait } from '#waits/closer';
import { PostCommit } from '#shared/post-commit';
import { metrics } from '#shared/metrics';
import { textHash } from '#shared/text';
import { withTx } from '#db/connection';
import { insertRun, type RunRecord } from '#db/runs';
import { insertInFlight } from '#db/step-executions';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { enqueue } from '#jobs/enqueue';
import type { ClaimedJob } from '#jobs/port';
import { createFakePlatform, type FakePlatform } from '#platform/fake/fake-platform';
import type { EngineConfig, SendDeps } from '../send.ts';
import { createExecuteStepHandler } from './execute-step.ts';

const NOW = new Date('2026-01-01T00:00:00Z');
const log = pino({ enabled: false });
const signal = new AbortController().signal;
const config: EngineConfig = {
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
};
let db: TestDatabase;
let clock: FakeClock;
let fake: FakePlatform;
let run: RunRecord;
let job: ClaimedJob;
let automationId: string;
let versionId: string;
const definition: unknown = JSON.parse(
  readFileSync(
    new URL('../../../tests/fixtures/definitions/reference-flow.json', import.meta.url),
    'utf8',
  ),
);

beforeAll(async () => {
  db = await startTestDatabase();
});
afterAll(async () => {
  await (db as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await db.reset();
  clock = new FakeClock(NOW);
  fake = createFakePlatform({ clock });
  automationId = randomUUID();
  versionId = randomUUID();
  await withTx(db.db, async (tx) => {
    await createAutomation(tx, {
      id: automationId,
      versionId,
      accountId: 'account',
      name: 'test',
      definition,
      now: NOW,
    });
    const row = await insertRun(tx, {
      id: randomUUID(),
      automationId,
      automationVersionId: versionId,
      platform: 'instagram',
      accountId: 'account',
      triggerCommentId: 'comment',
      triggerParentCommentId: null,
      postId: 'post',
      contactIgsid: 'person',
      triggerAuthorId: 'person',
      triggerCommentAt: NOW,
      triggerKey: 'trigger',
      onceKey: null,
      now: NOW,
    });
    if (row === null) throw new Error('run missing');
    run = row;
    await upsertAccountOnPublish(tx, {
      id: randomUUID(),
      accountId: 'account',
      now: NOW,
      buckets: config.buckets,
    });
    await enqueue(tx, {
      kind: 'execute_step',
      body: { runId: row.id, cursorSeq: 0 },
      dedupeKey: `step:${row.id}:0`,
      accountId: 'account',
      envelope: { runId: row.id, accountId: 'account' },
      runAt: NOW,
      now: NOW,
    });
  });
  await claimNext();
});
async function claimNext(): Promise<void> {
  const [claimed] = await claim(db.db, {
    hooks: testDeadHooks,
    now: clock.now(),
    limit: 1,
    leaseMs: 60000,
    log,
  });
  if (claimed === undefined) throw new Error('job missing');
  const activated = await withTx(db.db, (tx) => activate(tx, claimed, clock, signal));
  if (activated.status !== 'activated') throw new Error('activation failed');
  job = { ...claimed, attempts: activated.attempts };
}
function deps(): SendDeps {
  return { hooks: testDeadHooks, db: db.db, clock, log, gateway: fake.gateway, config };
}
async function execute(): Promise<void> {
  await createExecuteStepHandler(deps())({ job, body: job.body, signal, clock, log });
}

describe('ADR-0005 step execution', () => {
  it('a step success advances the cursor and enqueues the next step', async () => {
    await execute();
    const current = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', run.id)
      .executeTakeFirstOrThrow();
    expect(current.cursor).toBe(1);
    expect(current.cursor_seq).toBe(1);
    const jobs = await db.sql.selectFrom('jobs').selectAll().execute();
    expect(jobs).toContainEqual(
      expect.objectContaining({
        kind: 'execute_step',
        status: 'queued',
        account_id: 'account',
        dedupe_key: `step:${run.id}:1`,
        payload: {
          body: { runId: run.id, cursorSeq: 1 },
          envelope: { runId: run.id, accountId: 'account' },
        },
      }),
    );
    expect(fake.calls.filter((call) => call.method === 'replyToComment')).toHaveLength(1);
  });
});

describe('ADR-0002 wait cancellation fence', () => {
  it('does not open a wait when the run moves while its user key is locked', async () => {
    await execute();
    await claimNext();
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query(
        "SELECT pg_advisory_xact_lock(hashtextextended('instagram:account:person', 0))",
      );
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = execute();
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      await blocker.query(
        "UPDATE runs SET status = 'cancelled', end_reason = 'cancelled', ended_at = $2, version = version + 1 WHERE id = $1",
        [run.id, NOW],
      );
      await blocker.query('COMMIT');
      await pending;
      expect(
        await db.sql.selectFrom('waits').selectAll().where('run_id', '=', run.id).execute(),
      ).toHaveLength(0);
      expect(
        await db.sql.selectFrom('jobs').selectAll().where('kind', '=', 'send_prompt').execute(),
      ).toHaveLength(0);
      expect(
        (
          await db.sql
            .selectFrom('jobs')
            .select('status')
            .where('id', '=', job.id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('done');
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });
});

describe('ADR-0002 wait queues', () => {
  it('a second run of the same user queues its wait', async () => {
    await execute();
    await claimNext();
    await execute();
    await db.sql
      .updateTable('jobs')
      .set({ status: 'done', finished_at: NOW })
      .where('kind', '=', 'send_prompt')
      .execute();
    const secondId = randomUUID();
    await withTx(db.db, async (tx) => {
      const second = await insertRun(tx, {
        id: secondId,
        automationId,
        automationVersionId: versionId,
        platform: 'instagram',
        accountId: 'account',
        triggerCommentId: 'comment-2',
        triggerParentCommentId: null,
        postId: 'post',
        contactIgsid: 'person',
        triggerAuthorId: 'person',
        triggerCommentAt: NOW,
        triggerKey: 'trigger-2',
        onceKey: null,
        now: NOW,
      });
      if (second === null) throw new Error('second run missing');
      await enqueue(tx, {
        kind: 'execute_step',
        body: { runId: secondId, cursorSeq: 0 },
        dedupeKey: `step:${secondId}:0`,
        accountId: 'account',
        envelope: { runId: secondId, accountId: 'account' },
        runAt: NOW,
        now: NOW,
      });
    });
    await claimNext();
    await execute();
    await claimNext();
    await execute();
    const waits = await db.sql
      .selectFrom('waits')
      .select(['status', 'prompt_kind'])
      .orderBy('status')
      .execute();
    expect(waits).toEqual([
      { status: 'open', prompt_kind: 'private_reply' },
      { status: 'queued', prompt_kind: 'private_reply' },
    ]);
    expect(
      await db.sql.selectFrom('jobs').selectAll().where('kind', '=', 'send_prompt').execute(),
    ).toHaveLength(1);
  });
});

describe('ADR-0003 pinned definitions', () => {
  it('the key-set check fails when registries diverge', () => {
    expect(() => assertSameStepKeys(STEP_TYPES, Object.keys(ENGINE_EXECUTORS))).not.toThrow();
    expect(() => assertSameStepKeys(STEP_TYPES, ['reply_comment'])).toThrow(
      'step registries diverge',
    );
  });

  it('a new step type is rescheduled with an alert while the run remains active', async () => {
    await db.sql
      .updateTable('automation_versions')
      .set({
        definition: JSON.stringify({
          schemaVersion: 1,
          trigger: { type: 'comment.keyword', posts: 'all', keywords: ['pricing'] },
          steps: [{ id: 'x', type: 'new_step' }],
        }),
      })
      .where('id', '=', versionId)
      .execute();
    const before = (await metrics.definitionReparseFailuresTotal.get()).values[0]?.value ?? 0;
    const errorLog = vi.spyOn(log, 'error');
    await execute();
    expect(errorLog).toHaveBeenCalledWith(
      { automationId, versionId, jobId: job.id },
      'stored definition failed reparse',
    );
    errorLog.mockRestore();
    const row = await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('id', '=', job.id)
      .executeTakeFirstOrThrow();
    const current = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', run.id)
      .executeTakeFirstOrThrow();
    expect(row.status).toBe('queued');
    expect(row.run_at).toEqual(new Date(NOW.getTime() + 300000));
    expect(row.attempts).toBe(0);
    expect(current.status).toBe('active');
    expect((await metrics.definitionReparseFailuresTotal.get()).values[0]?.value).toBe(before + 1);
  });

  it('edit while a run waits uses the old version text after an answer', async () => {
    await execute();
    await claimNext();
    await execute();
    const wait = await db.sql
      .selectFrom('waits')
      .selectAll()
      .where('run_id', '=', run.id)
      .executeTakeFirstOrThrow();
    expect(wait.status).toBe('open');
    expect(wait.prompt_kind).toBe('private_reply');
    const prompt = await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('kind', '=', 'send_prompt')
      .executeTakeFirstOrThrow();
    expect(prompt.status).toBe('queued');
    const v2: unknown = JSON.parse(
      readFileSync(
        new URL('../../../tests/fixtures/definitions/reference-flow.json', import.meta.url),
        'utf8',
      ).replace('Here you go:', 'NEW VERSION:'),
    );
    await withTx(db.db, (tx) =>
      publishVersion(tx, {
        automationId,
        accountId: 'account',
        versionId: randomUUID(),
        definition: v2,
        now: NOW,
      }),
    );
    const post = new PostCommit();
    await withTx(db.db, async (tx) => {
      await upsertInboundContact(tx, {
        id: randomUUID(),
        key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
        lastInboundAt: NOW,
      });
      await closeWait(tx, {
        waitId: wait.id,
        to: 'satisfied',
        endReason: 'answered',
        runEffect: {
          kind: 'advance',
          hasNextStep: true,
          contextSet: { key: 'email', value: 'user@example.com' },
        },
        now: NOW,
        clock,
        promotion: config.promotion,
        post,
        log,
      });
    });
    post.flush();
    // The already-enqueued prompt belongs to the closed wait and is irrelevant to this handler test.
    await db.sql
      .updateTable('jobs')
      .set({ status: 'done', finished_at: NOW })
      .where('id', '=', prompt.id)
      .execute();
    await claimNext();
    await execute();
    const sent = fake.calls.find((call) => call.method === 'sendMessage');
    expect(sent?.input).toMatchObject({
      recipientIgsid: 'person',
      text: 'Here you go: https://example.com (user@example.com)',
    });
    const current = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', run.id)
      .executeTakeFirstOrThrow();
    expect(current.status).toBe('ended');
    expect(current.end_reason).toBe('completed');
  });
});

describe('ADR-0005 guards and cancelled jobs', () => {
  it('an expired public reply records its guard and advances', async () => {
    await db.sql
      .updateTable('runs')
      .set({ trigger_comment_at: new Date(NOW.getTime() - 24 * 3600000) })
      .where('id', '=', run.id)
      .execute();
    await execute();
    const attempt = await db.sql
      .selectFrom('step_executions')
      .selectAll()
      .where('run_id', '=', run.id)
      .executeTakeFirstOrThrow();
    const current = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', run.id)
      .executeTakeFirstOrThrow();
    expect(attempt.error_class).toBe('expired');
    expect(current.cursor).toBe(1);
    expect(fake.calls).toHaveLength(0);
  });
  it('a cancelled run completes the job without a platform call', async () => {
    await db.sql
      .updateTable('runs')
      .set({ status: 'cancelled', end_reason: 'cancelled', ended_at: NOW })
      .where('id', '=', run.id)
      .execute();
    await execute();
    expect(fake.calls).toHaveLength(0);
    expect(
      (
        await db.sql
          .selectFrom('jobs')
          .select('status')
          .where('id', '=', job.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('done');
  });
  it.each([false, true])(
    'a cancelled run settles only its own in-flight attempt with stale lease %s',
    async (staleLease) => {
      const ownId = randomUUID();
      const otherId = randomUUID();
      await withTx(db.db, async (tx) => {
        for (const [id, sendKey] of [
          [ownId, job.dedupeKey],
          [otherId, 'other-send-key'],
        ] as const) {
          if (sendKey === null) throw new Error('missing send key');
          await insertInFlight(tx, {
            id,
            runId: run.id,
            stepId: 'ack',
            cursorSeq: 0,
            sendKey,
            attempt: 1,
            channel: 'public_reply',
            renderedTextHash: textHash('ack'),
            now: NOW,
          });
        }
      });
      await db.sql
        .updateTable('runs')
        .set({ status: 'cancelled', end_reason: 'cancelled', ended_at: NOW })
        .where('id', '=', run.id)
        .execute();
      if (staleLease)
        await db.sql
          .updateTable('jobs')
          .set({ lease_token: randomUUID() })
          .where('id', '=', job.id)
          .execute();
      await execute();
      const attempts = await db.sql
        .selectFrom('step_executions')
        .select(['id', 'status', 'finished_at'])
        .where('run_id', '=', run.id)
        .execute();
      expect(attempts.find((entry) => entry.id === ownId)).toMatchObject({
        status: staleLease ? 'in_flight' : 'unknown',
        finished_at: staleLease ? null : NOW,
      });
      expect(attempts.find((entry) => entry.id === otherId)?.status).toBe('in_flight');
      expect(
        (
          await db.sql
            .selectFrom('jobs')
            .select('status')
            .where('id', '=', job.id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe(staleLease ? 'running' : 'done');
      expect(fake.calls).toHaveLength(0);
    },
  );
  it('rolls back the orphan settlement when the lease expires while the attempt is locked', async () => {
    const id = randomUUID();
    if (job.dedupeKey === null) throw new Error('missing send key');
    await withTx(db.db, (tx) =>
      insertInFlight(tx, {
        id,
        runId: run.id,
        stepId: 'ack',
        cursorSeq: 0,
        sendKey: job.dedupeKey as string,
        attempt: 1,
        channel: 'public_reply',
        renderedTextHash: textHash('ack'),
        now: NOW,
      }),
    );
    await db.sql
      .updateTable('runs')
      .set({ status: 'cancelled', end_reason: 'cancelled', ended_at: NOW })
      .where('id', '=', run.id)
      .execute();
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM step_executions WHERE id = $1 FOR UPDATE', [id]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = execute();
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      clock.advance(61000);
      await blocker.query('COMMIT');
      await pending;
      expect(
        (
          await db.sql
            .selectFrom('step_executions')
            .select('status')
            .where('id', '=', id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('in_flight');
      expect(
        (
          await db.sql
            .selectFrom('jobs')
            .select('status')
            .where('id', '=', job.id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('running');
      expect(fake.calls).toHaveLength(0);
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });
  it('a job cancelled after its first read does not send', async () => {
    let enter: (() => void) | undefined;
    let release: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      enter = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const original = automationRepo.getVersionById;
    const spy = vi.spyOn(automationRepo, 'getVersionById').mockImplementation(async (...args) => {
      enter?.();
      await gate;
      return original(...args);
    });
    try {
      const pending = execute();
      await started;
      await db.sql
        .updateTable('runs')
        .set({ status: 'cancelled', end_reason: 'cancelled', ended_at: NOW })
        .where('id', '=', run.id)
        .execute();
      release?.();
      await pending;
      expect(fake.calls).toHaveLength(0);
    } finally {
      spy.mockRestore();
    }
  });
  it.each(['cancel', 'advance'] as const)(
    'a %s committed while account acquisition waits prevents the send',
    async (change) => {
      const blocker = await db.pool.connect();
      try {
        await blocker.query('BEGIN');
        await blocker.query("SELECT id FROM accounts WHERE account_id = 'account' FOR UPDATE");
        const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
          ?.pid;
        if (pid === undefined) throw new Error('missing blocker pid');
        const pending = execute();
        await vi.waitFor(async () => {
          const waiters = await db.pool.query<{ blocked: boolean }>(
            'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
            [pid],
          );
          expect(waiters.rows[0]?.blocked).toBe(true);
        });
        if (change === 'cancel') {
          await db.sql
            .updateTable('runs')
            .set({ status: 'cancelled', end_reason: 'cancelled', ended_at: NOW })
            .where('id', '=', run.id)
            .execute();
        } else {
          await db.sql
            .updateTable('runs')
            .set({ cursor: 1, cursor_seq: 1, version: 1 })
            .where('id', '=', run.id)
            .execute();
        }
        await blocker.query('COMMIT');
        await pending;
        expect(fake.calls).toHaveLength(0);
        expect(
          await db.sql
            .selectFrom('step_executions')
            .selectAll()
            .where('run_id', '=', run.id)
            .execute(),
        ).toHaveLength(0);
        expect(
          Number(
            (
              await db.sql
                .selectFrom('accounts')
                .select('send_tokens')
                .where('account_id', '=', 'account')
                .executeTakeFirstOrThrow()
            ).send_tokens,
          ),
        ).toBe(10);
        expect(
          (
            await db.sql
              .selectFrom('jobs')
              .select('status')
              .where('id', '=', job.id)
              .executeTakeFirstOrThrow()
          ).status,
        ).toBe('done');
      } finally {
        await blocker.query('ROLLBACK');
        blocker.release();
      }
    },
  );
  it('a DM with no inbound window fails the run', async () => {
    await db.sql
      .updateTable('runs')
      .set({ cursor: 2, cursor_seq: 2, context: JSON.stringify({ email: 'user@example.com' }) })
      .where('id', '=', run.id)
      .execute();
    await db.sql
      .updateTable('jobs')
      .set({
        payload: JSON.stringify({
          body: { runId: run.id, cursorSeq: 2 },
          envelope: { runId: run.id, accountId: 'account' },
        }),
      })
      .where('id', '=', job.id)
      .execute();
    await createExecuteStepHandler(deps())({
      job,
      body: { runId: run.id, cursorSeq: 2 },
      signal,
      clock,
      log,
    });
    const current = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', run.id)
      .executeTakeFirstOrThrow();
    expect(current.status).toBe('failed');
    expect(current.end_reason).toBe('window_closed');
    expect(fake.calls).toHaveLength(0);
  });
});
