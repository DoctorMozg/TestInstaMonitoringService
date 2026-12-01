import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import pino from 'pino';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from '#db/automations';
import { withTx } from '#db/connection';
import { getRun, insertRun } from '#db/runs';
import * as runs from '#db/runs';
import { finishAttempt, insertInFlight } from '#db/step-executions';
import { metrics } from '#shared/metrics';
import { openOrQueueWait } from '#waits/open-wait';
import * as closer from '#waits/closer';
import { RestartTransaction } from '#waits/user-lock';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { enqueue } from '#jobs/enqueue';
import { KIND_SPECS, SEND_KINDS } from '#jobs/kinds';
import { createRunner } from '#jobs/runner';
import { fail } from '#jobs/results';
import { PostCommit } from '#shared/post-commit';
import type { EngineConfig } from './send.ts';
import { registerEngineOnDead } from './on-dead.ts';
import { createCancelRunsHandler } from './cancel-runs.ts';
import { createFakePlatform } from '#platform/fake/fake-platform';

const now = new Date('2026-01-01T00:00:00Z');
const log = pino({ enabled: false });
const clock = new FakeClock(now);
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
let runId: string;
let versionId: string;
let registered: readonly string[];

beforeAll(async () => {
  db = await startTestDatabase();
  registered = registerEngineOnDead(testDeadHooks, { log, config, clock });
});
afterAll(async () => {
  await (db as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await db.reset();
  clock.set(now);
  runId = randomUUID();
  versionId = randomUUID();
});

async function setup(steps: unknown[]): Promise<void> {
  await withTx(db.db, async (tx) => {
    const automationId = randomUUID();
    await createAutomation(tx, {
      id: automationId,
      versionId,
      accountId: 'acct',
      name: 'test',
      definition: { schemaVersion: 1, steps },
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
  });
}

async function deadStep(rollback = false): Promise<void> {
  await withTx(db.db, (tx) =>
    enqueue(tx, {
      kind: 'execute_step',
      body: { runId, cursorSeq: 0 },
      dedupeKey: `step:${runId}:0`,
      accountId: 'acct',
      envelope: { runId, accountId: 'acct' },
      runAt: now,
      now,
    }),
  );
  await deadJob(`step:${runId}:0`, rollback);
}

async function deadJob(key: string, rollback = false): Promise<void> {
  await db.sql
    .updateTable('jobs')
    .set({ attempts: 4, payload_v: 2 })
    .where('dedupe_key', '=', key)
    .execute();
  const current = clock.now();
  const [job] = await claim(db.db, {
    hooks: testDeadHooks,
    now: current,
    limit: 1,
    leaseMs: 60000,
    log,
  });
  if (job === undefined) throw new Error('expected claimed job');
  const activation = await withTx(db.db, (tx) => activate(tx, job, clock, signal));
  if (activation.status !== 'activated') throw new Error('expected activated job');
  const post = new PostCommit();
  try {
    await withTx(db.db, async (tx) => {
      await fail(tx, job, { message: 'bad payload' }, { hooks: testDeadHooks, now: current, post });
      if (rollback) throw new Error('rollback test');
    });
  } catch (err) {
    post.discard();
    throw err;
  }
  post.flush();
}

describe('ADR-0001 send jobs with unreadable payloads', () => {
  it('registers exactly the send kinds', () => {
    expect(registered).toEqual(SEND_KINDS);
  });
  it('a future-version send reaches the unknown-version cap and settles its run without an attempt', async () => {
    await setup([{ id: 'send', type: 'send_message', text: 'link' }]);
    const key = `step:${runId}:0`;
    await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'execute_step',
        body: { runId, cursorSeq: 0 },
        dedupeKey: key,
        accountId: 'acct',
        envelope: { runId, accountId: 'acct' },
        runAt: now,
        now,
      }),
    );
    await db.sql
      .updateTable('jobs')
      .set({ payload_v: KIND_SPECS.execute_step.currentPayloadV + 1 })
      .where('dedupe_key', '=', key)
      .execute();
    let handled = 0;
    const runner = createRunner({
      db: db.db,
      clock,
      log,
      hooks: testDeadHooks,
      handlers: {
        execute_step: async () => {
          handled++;
        },
      },
      concurrency: 1,
      leaseMs: 60000,
      heartbeatMs: 10000,
      wallCapMs: 300000,
      pollMinMs: 100,
      pollMaxMs: 1000,
    });
    await runner.runOnce();
    const released = await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', key)
      .executeTakeFirstOrThrow();
    expect(released).toMatchObject({ status: 'queued', first_released_at: now, attempts: 0 });
    clock.advance(24 * 60 * 60 * 1000 + 1);
    await runner.runOnce();
    const dead = await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', key)
      .executeTakeFirstOrThrow();
    expect(dead).toMatchObject({ status: 'dead', last_error: 'unknown_payload_v' });
    expect(handled).toBe(0);
    expect(
      await db.sql.selectFrom('step_executions').select('id').where('run_id', '=', runId).execute(),
    ).toEqual([]);
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
  });
  it('a known send kind reaches dead and fails its run without an attempt', async () => {
    await setup([{ id: 'send', type: 'send_message', text: 'link' }]);
    await deadStep();
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('status')
        .where('dedupe_key', '=', `step:${runId}:0`)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'dead' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
  });
});

async function seedAttempt(
  key: string,
  stepId: string,
  channel: 'dm' | 'private_reply',
  status: 'unknown' | 'in_flight',
): Promise<void> {
  await withTx(db.db, async (tx) => {
    const id = randomUUID();
    await insertInFlight(tx, {
      id,
      runId,
      stepId,
      cursorSeq: 0,
      sendKey: key,
      attempt: 1,
      channel,
      renderedTextHash: 'hash',
      now,
    });
    if (status === 'unknown')
      await finishAttempt(tx, { id, status: 'unknown', errorClass: 'ambiguous', now });
  });
}

async function openPrompt(): Promise<string> {
  return withTx(db.db, async (tx) => {
    const run = await getRun(tx, runId);
    if (run === null) throw new Error('expected run');
    const opened = await openOrQueueWait(tx, {
      run,
      stepId: 'ask',
      promptKind: 'private_reply',
      now,
      queueCap: 3,
      post: new PostCommit(),
      log,
    });
    if (opened.wait === null) throw new Error('expected wait');
    return opened.wait.id;
  });
}

describe('ADR-0005 dead send outcomes', () => {
  it.each(['step', 'prompt'] as const)(
    'does not advance or deliver a %s when cancellation is pending',
    async (kind) => {
      await setup(
        kind === 'step'
          ? [
              { id: 'send', type: 'send_message', text: 'link' },
              { id: 'next', type: 'send_message', text: 'next' },
            ]
          : [{ id: 'ask', type: 'collect_input', timeout: '2h' }],
      );
      const waitId = kind === 'prompt' ? await openPrompt() : null;
      const key = waitId === null ? `step:${runId}:0` : `prompt:${waitId}`;
      await seedAttempt(key, kind === 'step' ? 'send' : 'ask', 'dm', 'in_flight');
      await withTx(db.db, (tx) =>
        enqueue(tx, {
          kind: 'cancel_runs',
          body: {
            automationVersionId: versionId,
            requestId: 'cancel',
            requestedAt: new Date(now.getTime() + 1000).toISOString(),
          },
          dedupeKey: `cancel:${versionId}:cancel`,
          accountId: 'acct',
          envelope: { accountId: 'acct' },
          runAt: new Date(now.getTime() + 60000),
          now,
        }),
      );
      if (kind === 'step') await deadStep();
      else await deadJob(key);
      expect(
        await db.sql
          .selectFrom('runs')
          .select(['status', 'cursor', 'cursor_seq'])
          .where('id', '=', runId)
          .executeTakeFirstOrThrow(),
      ).toEqual({ status: 'active', cursor: 0, cursor_seq: 0 });
      expect(
        await db.sql
          .selectFrom('step_executions')
          .select('status')
          .where('send_key', '=', key)
          .executeTakeFirstOrThrow(),
      ).toEqual({ status: 'unknown' });
      expect(
        await db.sql
          .selectFrom('waits')
          .select(['status', 'prompt_sent_at', 'timeout_at'])
          .where('run_id', '=', runId)
          .execute(),
      ).toEqual(
        kind === 'prompt' ? [{ status: 'open', prompt_sent_at: null, timeout_at: null }] : [],
      );
      clock.advance(60000);
      const [cancel] = await claim(db.db, {
        hooks: testDeadHooks,
        now: clock.now(),
        limit: 1,
        leaseMs: 60000,
        log,
      });
      if (cancel === undefined || cancel.kind !== 'cancel_runs')
        throw new Error('expected cancellation job');
      const activated = await withTx(db.db, (tx) => activate(tx, cancel, clock, signal));
      if (activated.status !== 'activated') throw new Error('expected cancellation activation');
      const gateway = createFakePlatform({ clock }).gateway;
      await createCancelRunsHandler({
        hooks: testDeadHooks,
        db: db.db,
        clock,
        log,
        config,
        gateway,
      })({
        job: { ...cancel, attempts: activated.attempts },
        body: cancel.body,
        clock,
        log,
        signal,
      });
      expect(
        await db.sql
          .selectFrom('runs')
          .select('status')
          .where('id', '=', runId)
          .executeTakeFirstOrThrow(),
      ).toEqual({ status: 'cancelled' });
      expect(
        await db.sql.selectFrom('waits').select('status').where('run_id', '=', runId).execute(),
      ).toEqual(kind === 'prompt' ? [{ status: 'cancelled' }] : []);
    },
  );
  it('an unknown DM advances the run and increments the channel metric', async () => {
    await setup([
      { id: 'send', type: 'send_message', text: 'link' },
      { id: 'next', type: 'send_message', text: 'next' },
    ]);
    const key = `step:${runId}:0`;
    await seedAttempt(key, 'send', 'dm', 'in_flight');
    const before =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'dm',
      )?.value ?? 0;
    await deadStep();
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select('status')
        .where('send_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'unknown' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'cursor', 'cursor_seq'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'active', cursor: 1, cursor_seq: 1 });
    expect(
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'dm',
      )?.value,
    ).toBe(before + 1);
  });
  it('does not count an unknown delivery when the dead-mark transaction rolls back', async () => {
    await setup([
      { id: 'send', type: 'send_message', text: 'link' },
      { id: 'next', type: 'send_message', text: 'next' },
    ]);
    const key = `step:${runId}:0`;
    await seedAttempt(key, 'send', 'dm', 'in_flight');
    const count = async (): Promise<number> =>
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'dm',
      )?.value ?? 0;
    const before = await count();
    await expect(deadStep(true)).rejects.toThrow('rollback test');
    expect(await count()).toBe(before);
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select('status')
        .where('send_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'in_flight' });
  });
  it('a dead reply_comment advances even when its definition fails strict parsing', async () => {
    await setup([
      { id: 'ack', type: 'reply_comment', invalid: true },
      { id: 'ask', type: 'collect_input' },
    ]);
    await deadStep();
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'cursor'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'active', cursor: 1 });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('kind')
        .where('dedupe_key', '=', `step:${runId}:1`)
        .executeTakeFirstOrThrow(),
    ).toEqual({ kind: 'execute_step' });
  });
  it('a missing step type fails the run', async () => {
    const errors = vi.spyOn(log, 'error');
    await setup([{ id: 'bad' }]);
    await deadStep();
    expect(
      errors.mock.calls.some((call) => call[1] === 'dead step has missing or unknown type'),
    ).toBe(true);
    errors.mockRestore();
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
  });
  it('a null type is treated as not reply_comment and logged at error', async () => {
    const errors = vi.spyOn(log, 'error');
    await setup([{ id: 'bad', type: null }]);
    await deadStep();
    expect(
      errors.mock.calls.some((call) => call[1] === 'dead step has missing or unknown type'),
    ).toBe(true);
    errors.mockRestore();
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('dedupe_key', '=', `step:${runId}:1`)
        .executeTakeFirst(),
    ).toBeUndefined();
  });
  it.each(['unknown', 'in_flight'] as const)(
    'fails a run with an unknown step type and %s attempt',
    async (status) => {
      await setup([{ id: 'bad', type: 'future_step' }]);
      await seedAttempt(`step:${runId}:0`, 'bad', 'dm', status);
      await deadStep();
      expect(
        await db.sql
          .selectFrom('runs')
          .select(['status', 'end_reason'])
          .where('id', '=', runId)
          .executeTakeFirstOrThrow(),
      ).toEqual({ status: 'failed', end_reason: 'send_failed' });
      expect(
        await db.sql
          .selectFrom('jobs')
          .select('id')
          .where('dedupe_key', '=', `step:${runId}:1`)
          .executeTakeFirst(),
      ).toBeUndefined();
    },
  );
  it('an unknown prompt starts its timeout using the original attempt start', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '2h' }]);
    const waitId = await openPrompt();
    const key = `prompt:${waitId}`;
    await seedAttempt(key, 'ask', 'private_reply', 'unknown');
    clock.advance(25 * 3600000);
    await deadJob(key);
    expect(
      await db.sql
        .selectFrom('waits')
        .select(['status', 'prompt_sent_at', 'timeout_at'])
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({
      status: 'open',
      prompt_sent_at: now,
      timeout_at: new Date(now.getTime() + 7200000),
    });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('run_at')
        .where('dedupe_key', '=', `timeout:${waitId}`)
        .executeTakeFirstOrThrow(),
    ).toEqual({ run_at: new Date(now.getTime() + 7200000) });
  });
  it('a dead prompt with no attempt fails its run and wait', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
    const waitId = await openPrompt();
    await deadJob(`prompt:${waitId}`);
    expect(
      await db.sql
        .selectFrom('waits')
        .select(['status', 'end_reason'])
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'expired', end_reason: 'send_failed' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
  });
});

describe('ADR-0008 wait and run consistency', () => {
  it('a failed prompt promotes the next queued wait', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
    const firstId = await openPrompt();
    const secondId = await withTx(db.db, async (tx) => {
      const first = await getRun(tx, runId);
      if (first === null) throw new Error('expected run');
      const second = await insertRun(tx, {
        id: randomUUID(),
        automationId: first.automationId,
        automationVersionId: first.automationVersionId,
        platform: 'instagram',
        accountId: 'acct',
        triggerCommentId: 'comment-2',
        triggerParentCommentId: null,
        postId: 'post',
        contactIgsid: 'person',
        triggerAuthorId: 'person',
        triggerCommentAt: now,
        triggerKey: 'trigger-2',
        onceKey: null,
        now,
      });
      if (second === null) throw new Error('expected second run');
      const queued = await openOrQueueWait(tx, {
        run: second,
        stepId: 'ask',
        promptKind: 'private_reply',
        now,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
      if (queued.wait === null) throw new Error('expected queued wait');
      expect(queued.outcome).toBe('queued');
      return queued.wait.id;
    });
    await deadJob(`prompt:${firstId}`);
    expect(
      await db.sql
        .selectFrom('waits')
        .select('status')
        .where('id', '=', secondId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'open' });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('kind')
        .where('dedupe_key', '=', `prompt:${secondId}`)
        .executeTakeFirstOrThrow(),
    ).toEqual({ kind: 'send_prompt' });
  });
  it('an unreadable timeout defaults to 24 hours without strict parsing', async () => {
    const errors = vi.spyOn(log, 'error');
    await setup([{ id: 'ask', type: 'collect_input', timeout: 'nonsense' }]);
    const waitId = await openPrompt();
    await seedAttempt(`prompt:${waitId}`, 'ask', 'private_reply', 'unknown');
    await deadJob(`prompt:${waitId}`);
    expect(
      await db.sql
        .selectFrom('waits')
        .select('timeout_at')
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ timeout_at: new Date(now.getTime() + 86400000) });
    expect(
      errors.mock.calls.some(
        (call) => call[1] === 'prompt timeout missing or unreadable; using 24h',
      ),
    ).toBe(true);
    errors.mockRestore();
  });
  it('a dead retry prompt with an unknown attempt leaves its wait open', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
    const waitId = await openPrompt();
    await db.sql
      .updateTable('jobs')
      .set({ status: 'done', finished_at: now })
      .where('dedupe_key', '=', `prompt:${waitId}`)
      .execute();
    const key = `retry:${waitId}:1`;
    await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'send_retry_prompt',
        body: { waitId, invalidCount: 1 },
        dedupeKey: key,
        accountId: 'acct',
        envelope: { runId, waitId, accountId: 'acct' },
        runAt: now,
        now,
      }),
    );
    await seedAttempt(key, 'ask', 'dm', 'unknown');
    const before =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'dm',
      )?.value ?? 0;
    await deadJob(key);
    expect(
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'dm',
      )?.value,
    ).toBe(before + 1);
    expect(
      await db.sql
        .selectFrom('waits')
        .select(['status', 'prompt_sent_at', 'timeout_at'])
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'open', prompt_sent_at: null, timeout_at: null });
  });
  it('leaves a closed wait unchanged and marks its in-flight attempt unknown', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
    const waitId = await openPrompt();
    const key = `prompt:${waitId}`;
    await seedAttempt(key, 'ask', 'private_reply', 'in_flight');
    await db.sql
      .updateTable('waits')
      .set({ status: 'cancelled', end_reason: 'cancelled' })
      .where('id', '=', waitId)
      .execute();
    await deadJob(key);
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select('status')
        .where('send_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'unknown' });
  });
});

describe('ADR-0001 dead-letter fencing', () => {
  it('a known failed attempt fails its non-reply run', async () => {
    await setup([{ id: 'send', type: 'send_message', text: 'link' }]);
    const key = `step:${runId}:0`;
    await seedAttempt(key, 'send', 'dm', 'in_flight');
    const attempt = await db.sql
      .selectFrom('step_executions')
      .select('id')
      .where('send_key', '=', key)
      .executeTakeFirstOrThrow();
    await withTx(db.db, (tx) =>
      finishAttempt(tx, { id: attempt.id, status: 'failed', errorClass: 'permanent', now }),
    );
    await deadStep();
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
  });
  it('an already ended run is not advanced or failed', async () => {
    await setup([
      { id: 'ack', type: 'reply_comment' },
      { id: 'next', type: 'send_message' },
    ]);
    const key = `step:${runId}:0`;
    await seedAttempt(key, 'ack', 'dm', 'in_flight');
    await db.sql
      .updateTable('runs')
      .set({ status: 'cancelled', end_reason: 'cancelled', ended_at: now })
      .where('id', '=', runId)
      .execute();
    await deadStep();
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'cursor'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'cancelled', cursor: 0 });
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select('status')
        .where('send_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'unknown' });
  });
});

it('checks a promoted wait window after a blocked dead-letter settlement', async () => {
  await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
  const firstId = await openPrompt();
  const secondId = await withTx(db.db, async (tx) => {
    const first = await getRun(tx, runId);
    if (first === null) throw new Error('expected run');
    const second = await insertRun(tx, {
      id: randomUUID(),
      automationId: first.automationId,
      automationVersionId: first.automationVersionId,
      platform: 'instagram',
      accountId: 'acct',
      triggerCommentId: 'old-comment',
      triggerParentCommentId: null,
      postId: 'post',
      contactIgsid: 'person',
      triggerAuthorId: 'person',
      triggerCommentAt: new Date(now.getTime() - 7 * 86400000 + 7000),
      triggerKey: 'old-trigger',
      onceKey: null,
      now,
    });
    if (second === null) throw new Error('expected second run');
    const queued = await openOrQueueWait(tx, {
      run: second,
      stepId: 'ask',
      promptKind: 'private_reply',
      now,
      queueCap: 3,
      post: new PostCommit(),
      log,
    });
    if (queued.outcome !== 'queued') throw new Error('expected queued wait');
    return queued.wait.id;
  });
  const blocker = await db.pool.connect();
  try {
    await blocker.query('BEGIN');
    await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [runId]);
    const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
      ?.pid;
    if (pid === undefined) throw new Error('missing blocker pid');
    const pending = deadJob(`prompt:${firstId}`);
    await vi.waitFor(async () => {
      const result = await db.pool.query<{ blocked: boolean }>(
        'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
        [pid],
      );
      expect(result.rows[0]?.blocked).toBe(true);
    });
    clock.advance(4000);
    await blocker.query('COMMIT');
    await pending;
    expect(
      await db.sql
        .selectFrom('waits')
        .select(['status', 'end_reason'])
        .where('id', '=', secondId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'expired', end_reason: 'window_guard' });
  } finally {
    await blocker.query('ROLLBACK');
    blocker.release();
  }
});

describe('ADR-0001 public reply dead outcomes', () => {
  it.each(['no attempt', 'failed attempt'] as const)(
    'records unknown without advancing when cancellation is pending and there is %s',
    async (attempt) => {
      await setup([
        { id: 'ack', type: 'reply_comment' },
        { id: 'next', type: 'send_message' },
      ]);
      const key = `step:${runId}:0`;
      if (attempt === 'failed attempt') {
        await seedAttempt(key, 'ack', 'dm', 'in_flight');
        const row = await db.sql
          .selectFrom('step_executions')
          .select('id')
          .where('send_key', '=', key)
          .executeTakeFirstOrThrow();
        await withTx(db.db, (tx) =>
          finishAttempt(tx, { id: row.id, status: 'failed', errorClass: 'permanent', now }),
        );
      }
      await withTx(db.db, (tx) =>
        enqueue(tx, {
          kind: 'cancel_runs',
          body: {
            automationVersionId: versionId,
            requestId: 'cancel',
            requestedAt: new Date(now.getTime() + 1000).toISOString(),
          },
          dedupeKey: `cancel:${versionId}:cancel`,
          accountId: 'acct',
          envelope: { accountId: 'acct' },
          runAt: new Date(now.getTime() + 60000),
          now,
        }),
      );
      await deadStep();
      expect(
        await db.sql
          .selectFrom('step_outcomes')
          .select(['step_id', 'status'])
          .where('run_id', '=', runId)
          .executeTakeFirst(),
      ).toEqual({ step_id: 'ack', status: 'unknown' });
      expect(
        await db.sql
          .selectFrom('runs')
          .select(['status', 'cursor'])
          .where('id', '=', runId)
          .executeTakeFirstOrThrow(),
      ).toEqual({ status: 'active', cursor: 0 });
    },
  );
  it('records an explicit unknown outcome without fabricating a send attempt', async () => {
    await setup([
      { id: 'ack', type: 'reply_comment', invalid: true },
      { id: 'next', type: 'collect_input' },
    ]);
    await deadStep();
    expect(
      await db.sql
        .selectFrom('step_outcomes')
        .selectAll()
        .where('run_id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({
      run_id: runId,
      cursor_seq: 0,
      step_id: 'ack',
      send_key: `step:${runId}:0`,
      status: 'unknown',
      reason: 'dead_reply_comment',
      recorded_at: now,
    });
    expect(
      await db.sql.selectFrom('step_executions').selectAll().where('run_id', '=', runId).execute(),
    ).toEqual([]);
  });
  it('preserves a failed attempt alongside the unknown step outcome', async () => {
    await setup([
      { id: 'ack', type: 'reply_comment', invalid: true },
      { id: 'next', type: 'collect_input' },
    ]);
    const key = `step:${runId}:0`;
    await seedAttempt(key, 'ack', 'dm', 'in_flight');
    const old = await db.sql
      .selectFrom('step_executions')
      .select('id')
      .where('send_key', '=', key)
      .executeTakeFirstOrThrow();
    await withTx(db.db, (tx) =>
      finishAttempt(tx, { id: old.id, status: 'failed', errorClass: 'permanent', now }),
    );
    await deadStep();
    expect(
      await db.sql
        .selectFrom('step_outcomes')
        .select(['step_id', 'status'])
        .where('run_id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ step_id: 'ack', status: 'unknown' });
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select(['id', 'status'])
        .where('send_key', '=', key)
        .execute(),
    ).toEqual([{ id: old.id, status: 'failed' }]);
  });
  it('uses an explicit placeholder and logs if a raw reply step has no ID', async () => {
    const errors = vi.spyOn(log, 'error');
    try {
      await setup([{ type: 'reply_comment' }, { id: 'next', type: 'collect_input' }]);
      await deadStep();
      expect(
        await db.sql
          .selectFrom('step_outcomes')
          .select('step_id')
          .where('run_id', '=', runId)
          .executeTakeFirstOrThrow(),
      ).toEqual({ step_id: 'missing-step-id:0' });
      expect(
        errors.mock.calls.some((call) => call[1] === 'dead reply step has missing raw ID'),
      ).toBe(true);
    } finally {
      errors.mockRestore();
    }
  });
});

describe('ADR-0001 transactional dead-letter recovery', () => {
  it('a max-attempt lease reclaim settles the send job and its run', async () => {
    await setup([{ id: 'send', type: 'send_message', text: 'x' }]);
    const key = `step:${runId}:0`;
    await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'execute_step',
        body: { runId, cursorSeq: 0 },
        dedupeKey: key,
        accountId: 'acct',
        envelope: { runId, accountId: 'acct' },
        runAt: now,
        now,
      }),
    );
    await db.sql
      .updateTable('jobs')
      .set({
        status: 'running',
        attempts: 5,
        attempt_started: true,
        lease_token: randomUUID(),
        lease_until: new Date(now.getTime() - 1),
      })
      .where('dedupe_key', '=', key)
      .execute();
    expect(
      await claim(db.db, { hooks: testDeadHooks, now, limit: 1, leaseMs: 60000, log }),
    ).toEqual([]);
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('status')
        .where('dedupe_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'dead' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
  });
  it('a restarted closer rolls back the dead mark and leaves the job running', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
    const waitId = await openPrompt();
    const key = `prompt:${waitId}`;
    await db.sql.updateTable('jobs').set({ attempts: 4 }).where('dedupe_key', '=', key).execute();
    const [job] = await claim(db.db, { hooks: testDeadHooks, now, limit: 1, leaseMs: 60000, log });
    if (job === undefined) throw new Error('expected claimed job');
    const active = await withTx(db.db, (tx) => activate(tx, job, clock, signal));
    if (active.status !== 'activated') throw new Error('expected activated job');
    const spy = vi
      .spyOn(closer, 'closeWait')
      .mockRejectedValueOnce(new RestartTransaction('test key rekey'));
    try {
      await withTx(db.db, async (tx) => {
        await expect(
          fail(
            tx,
            job,
            { message: 'failure' },
            { hooks: testDeadHooks, now, post: new PostCommit() },
          ),
        ).rejects.toBeInstanceOf(RestartTransaction);
      });
    } finally {
      spy.mockRestore();
    }
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('status')
        .where('dedupe_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'running' });
    expect(
      await db.sql
        .selectFrom('waits')
        .select('status')
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'open' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select('status')
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'active' });
  });
  it('does not count a prompt delivered when its wait closes while settlement waits', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
    const waitId = await openPrompt();
    const key = `prompt:${waitId}`;
    await seedAttempt(key, 'ask', 'private_reply', 'unknown');
    const before =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'private_reply',
      )?.value ?? 0;
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query(
        "UPDATE waits SET status = 'cancelled', end_reason = 'cancelled' WHERE id = $1",
        [waitId],
      );
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = deadJob(key);
      await vi.waitFor(async () => {
        const result = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(result.rows[0]?.blocked).toBe(true);
      });
      await blocker.query('COMMIT');
      await pending;
      expect(
        (await metrics.sendUnknownDeliveredTotal.get()).values.find(
          (v) => v.labels['channel'] === 'private_reply',
        )?.value ?? 0,
      ).toBe(before);
      expect(
        await db.sql
          .selectFrom('jobs')
          .selectAll()
          .where('dedupe_key', '=', `timeout:${waitId}`)
          .execute(),
      ).toEqual([]);
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });
});

it('rolls back the audit outcome when dead-letter advancement fails', async () => {
  await setup([
    { id: 'ack', type: 'reply_comment' },
    { id: 'next', type: 'collect_input' },
  ]);
  const key = `step:${runId}:0`;
  await withTx(db.db, (tx) =>
    enqueue(tx, {
      kind: 'execute_step',
      body: { runId, cursorSeq: 0 },
      dedupeKey: key,
      accountId: 'acct',
      envelope: { runId, accountId: 'acct' },
      runAt: now,
      now,
    }),
  );
  await db.sql.updateTable('jobs').set({ attempts: 4 }).where('dedupe_key', '=', key).execute();
  const [job] = await claim(db.db, { hooks: testDeadHooks, now, limit: 1, leaseMs: 60000, log });
  if (job === undefined) throw new Error('expected claimed job');
  const active = await withTx(db.db, (tx) => activate(tx, job, clock, signal));
  if (active.status !== 'activated') throw new Error('expected activation');
  const spy = vi.spyOn(runs, 'advanceRun').mockRejectedValueOnce(new Error('advance failed'));
  try {
    await withTx(db.db, async (tx) => {
      await expect(
        fail(tx, job, { message: 'failed' }, { hooks: testDeadHooks, now, post: new PostCommit() }),
      ).rejects.toThrow('advance failed');
    });
  } finally {
    spy.mockRestore();
  }
  expect(
    await db.sql
      .selectFrom('jobs')
      .select('status')
      .where('dedupe_key', '=', key)
      .executeTakeFirstOrThrow(),
  ).toEqual({ status: 'running' });
  expect(
    await db.sql.selectFrom('step_outcomes').selectAll().where('run_id', '=', runId).execute(),
  ).toEqual([]);
});

describe('unreadable envelope identifiers', () => {
  it('marks the job dead when the run ID is malformed', async () => {
    await setup([{ id: 'send', type: 'send_message', text: 'link' }]);
    const key = `step:${runId}:0`;
    await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'execute_step',
        body: { runId, cursorSeq: 0 },
        dedupeKey: key,
        accountId: 'acct',
        envelope: { runId, accountId: 'acct' },
        runAt: now,
        now,
      }),
    );
    await seedAttempt(key, 'send', 'dm', 'in_flight');
    await db.sql
      .updateTable('jobs')
      .set({ payload: sql`jsonb_set(payload, '{envelope,runId}', to_jsonb('not-a-uuid'::text))` })
      .where('dedupe_key', '=', key)
      .execute();
    await deadJob(key);
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('status')
        .where('dedupe_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'dead' });
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select('status')
        .where('send_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'unknown' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select('status')
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'active' });
  });
  it('marks the job dead when the wait ID is malformed', async () => {
    await setup([{ id: 'ask', type: 'collect_input', timeout: '24h' }]);
    const waitId = await openPrompt();
    const key = `prompt:${waitId}`;
    await db.sql
      .updateTable('jobs')
      .set({ payload: sql`jsonb_set(payload, '{envelope,waitId}', to_jsonb('not-a-uuid'::text))` })
      .where('dedupe_key', '=', key)
      .execute();
    await deadJob(key);
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('status')
        .where('dedupe_key', '=', key)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'dead' });
    expect(
      await db.sql
        .selectFrom('waits')
        .select('status')
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'open' });
  });
});
