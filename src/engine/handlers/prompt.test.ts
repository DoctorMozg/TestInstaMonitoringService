import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../../tests/support/postgres.ts';
import { upsertAccountOnPublish } from '#db/accounts';
import { createAutomation } from '#db/automations';
import { withTx } from '#db/connection';
import { upsertInboundContact } from '#db/contacts';
import { insertEcho } from '#db/outbound-echoes';
import { enqueue } from '#jobs/enqueue';
import { alreadyReplied, code551, windowClosed } from '#platform/fake/scenarios';
import { metrics } from '#shared/metrics';
import { createSendRetryPromptHandler } from './send-retry-prompt.ts';
import { createWaitTimeoutHandler } from './wait-timeout.ts';
import { insertRun } from '#db/runs';
import * as runRepo from '#db/runs';
import { insertInFlight, finishAttempt } from '#db/step-executions';
import { textHash } from '#shared/text';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import type { ClaimedJob } from '#jobs/port';
import { createFakePlatform, type FakePlatform } from '#platform/fake/fake-platform';
import { PostCommit } from '#shared/post-commit';
import { openOrQueueWait } from '#waits/open-wait';
import type { EngineConfig, SendDeps } from '../send.ts';
import { createSendPromptHandler } from './send-prompt.ts';
import { failPrompt } from '../prompt-effects.ts';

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
const definition: unknown = JSON.parse(
  readFileSync(
    new URL('../../../tests/fixtures/definitions/reference-flow.json', import.meta.url),
    'utf8',
  ),
);
let db: TestDatabase;
let clock: FakeClock;
let fake: FakePlatform;
let waitId: string;
let runId: string;
let job: ClaimedJob;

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
  const automationId = randomUUID();
  const versionId = randomUUID();
  runId = randomUUID();
  await withTx(db.db, async (tx) => {
    await createAutomation(tx, {
      id: automationId,
      versionId,
      accountId: 'account',
      name: 'test',
      definition,
      now: NOW,
    });
    const run = await insertRun(tx, {
      id: runId,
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
    if (run === null) throw new Error('missing run');
    await upsertAccountOnPublish(tx, {
      id: randomUUID(),
      accountId: 'account',
      now: NOW,
      buckets: config.buckets,
    });
    const opened = await openOrQueueWait(tx, {
      run,
      stepId: 'ask',
      promptKind: 'private_reply',
      now: NOW,
      queueCap: 3,
      post: new PostCommit(),
      log,
    });
    if (opened.wait === null) throw new Error('missing wait');
    waitId = opened.wait.id;
  });
  await db.sql
    .updateTable('runs')
    .set({ cursor: 1, cursor_seq: 1 })
    .where('id', '=', runId)
    .execute();
  const [claimed] = await claim(db.db, {
    hooks: testDeadHooks,
    now: NOW,
    limit: 1,
    leaseMs: 60000,
    log,
  });
  if (claimed === undefined) throw new Error('missing job');
  const activation = await withTx(db.db, (tx) => activate(tx, claimed, clock, signal));
  if (activation.status !== 'activated') throw new Error('activation failed');
  job = { ...claimed, attempts: activation.attempts };
});
function deps(): SendDeps {
  return { hooks: testDeadHooks, db: db.db, clock, log, gateway: fake.gateway, config };
}

describe('ADR-0005 prompt delivery', () => {
  it('defers a queued prompt while its run is protected by cancellation', async () => {
    const run = await withTx(db.db, (tx) => runRepo.getRun(tx, runId));
    if (run === null) throw new Error('missing run');
    await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'cancel_runs',
        body: {
          automationVersionId: run.automationVersionId,
          requestId: 'req',
          requestedAt: new Date(NOW.getTime() + 1000).toISOString(),
        },
        dedupeKey: `cancel:${run.automationVersionId}:req`,
        accountId: run.accountId,
        envelope: { accountId: run.accountId },
        now: NOW,
        runAt: NOW,
      }),
    );
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    expect(fake.calls).toHaveLength(0);
    const promptJob = await db.sql
      .selectFrom('jobs')
      .select(['status', 'attempts'])
      .where('id', '=', job.id)
      .executeTakeFirstOrThrow();
    expect(promptJob).toEqual({ status: 'queued', attempts: 0 });
    const wait = await db.sql
      .selectFrom('waits')
      .select('status')
      .where('id', '=', waitId)
      .executeTakeFirstOrThrow();
    expect(wait.status).toBe('open');
  });
  it('a private reply prompt binds the recipient and starts its timeout', async () => {
    fake.comments.add({ id: 'comment', authorId: 'recipient', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    const wait = await db.sql
      .selectFrom('waits')
      .selectAll()
      .where('id', '=', waitId)
      .executeTakeFirstOrThrow();
    expect(wait).toMatchObject({
      contact_igsid: 'recipient',
      prompt_sent_at: NOW,
      timeout_at: new Date(NOW.getTime() + 86400000),
    });
    const timeout = await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('kind', '=', 'wait_timeout')
      .executeTakeFirstOrThrow();
    expect(timeout).toMatchObject({
      dedupe_key: `timeout:${waitId}`,
      run_at: wait.timeout_at,
      account_id: 'account',
      payload: { body: { waitId }, envelope: { runId, waitId, accountId: 'account' } },
    });
    expect(fake.calls.find((call) => call.method === 'sendPrivateReply')?.input).toMatchObject({
      text: "What's your email?",
    });
    expect(
      (
        await db.sql
          .selectFrom('runs')
          .select('cursor')
          .where('id', '=', runId)
          .executeTakeFirstOrThrow()
      ).cursor,
    ).toBe(1);
  });
});

async function claimJob(): Promise<ClaimedJob> {
  const [claimed] = await claim(db.db, {
    hooks: testDeadHooks,
    now: clock.now(),
    limit: 1,
    leaseMs: 60000,
    log,
  });
  if (claimed === undefined) throw new Error('missing job');
  const activated = await withTx(db.db, (tx) => activate(tx, claimed, clock, signal));
  if (activated.status !== 'activated') throw new Error('activation failed');
  return { ...claimed, attempts: activated.attempts };
}
async function inbound(): Promise<void> {
  await withTx(db.db, (tx) =>
    upsertInboundContact(tx, {
      id: randomUUID(),
      key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
      lastInboundAt: clock.now(),
    }),
  );
}
async function retryJob(): Promise<ClaimedJob> {
  await withTx(db.db, (tx) =>
    enqueue(tx, {
      kind: 'send_retry_prompt',
      body: { waitId, invalidCount: 1 },
      dedupeKey: `retry:${waitId}:1`,
      accountId: 'account',
      runAt: clock.now(),
      now: clock.now(),
      envelope: { runId, waitId, accountId: 'account' },
    }),
  );
  return claimJob();
}

async function unknownPrompt(channel: 'dm' | 'private_reply' = 'private_reply'): Promise<void> {
  if (job.dedupeKey === null) throw new Error('missing send key');
  const id = randomUUID();
  await withTx(db.db, async (tx) => {
    await insertInFlight(tx, {
      id,
      runId,
      stepId: 'ask',
      cursorSeq: 1,
      sendKey: job.dedupeKey as string,
      attempt: 1,
      channel,
      renderedTextHash: textHash("What's your email?"),
      now: NOW,
    });
    await finishAttempt(tx, { id, status: 'unknown', errorClass: 'ambiguous', now: NOW });
  });
}

describe('ADR-0005 prompt outcomes', () => {
  it('a DM prompt starts its timeout without advancing the cursor', async () => {
    await db.sql.updateTable('waits').set({ prompt_kind: 'dm' }).where('id', '=', waitId).execute();
    await inbound();
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    expect(fake.calls.find((call) => call.method === 'sendMessage')?.input).toMatchObject({
      text: "What's your email?",
    });
    expect(
      (
        await db.sql
          .selectFrom('waits')
          .select('timeout_at')
          .where('id', '=', waitId)
          .executeTakeFirstOrThrow()
      ).timeout_at,
    ).toEqual(new Date(NOW.getTime() + 86400000));
    expect(
      (
        await db.sql
          .selectFrom('runs')
          .select('cursor')
          .where('id', '=', runId)
          .executeTakeFirstOrThrow()
      ).cursor,
    ).toBe(1);
  });
  it('an already-replied private prompt stays unbound and starts a timeout', async () => {
    const before =
      (await metrics.waitUnboundTotal.get()).values.find(
        (v) => v.labels['cause'] === 'already_done',
      )?.value ?? 0;
    await unknownPrompt();
    clock.advance(10000);
    fake.script('sendPrivateReply', alreadyReplied());
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    expect(
      await db.sql
        .selectFrom('waits')
        .selectAll()
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toMatchObject({ contact_igsid: 'person', prompt_sent_at: NOW });
    expect(
      (await metrics.waitUnboundTotal.get()).values.find(
        (v) => v.labels['cause'] === 'already_done',
      )?.value,
    ).toBe(before + 1);
    expect(
      await db.sql.selectFrom('jobs').selectAll().where('kind', '=', 'wait_timeout').execute(),
    ).toHaveLength(1);
  });
  it('a confirmed resend uses its delivery time after an ambiguous attempt', async () => {
    await unknownPrompt();
    clock.advance(10000);
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    const wait = await db.sql
      .selectFrom('waits')
      .select(['prompt_sent_at', 'timeout_at'])
      .where('id', '=', waitId)
      .executeTakeFirstOrThrow();
    expect(wait).toEqual({
      prompt_sent_at: clock.now(),
      timeout_at: new Date(clock.now().getTime() + 86400000),
    });
  });
  it('a retry prompt is an in-window DM and does not restart the timeout', async () => {
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    const before = await db.sql
      .selectFrom('waits')
      .select('timeout_at')
      .where('id', '=', waitId)
      .executeTakeFirstOrThrow();
    await inbound();
    clock.advance(1000);
    const retry = await retryJob();
    await createSendRetryPromptHandler(deps())({
      job: retry,
      body: { waitId, invalidCount: 1 },
      signal,
      clock,
      log,
    });
    expect(fake.calls.find((call) => call.method === 'sendMessage')?.input).toMatchObject({
      text: "That doesn't look like an email, try again?",
    });
    expect(
      await db.sql
        .selectFrom('waits')
        .select('timeout_at')
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual(before);
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select('channel')
        .where('send_key', '=', `retry:${waitId}:1`)
        .executeTakeFirstOrThrow(),
    ).toEqual({ channel: 'dm' });
    expect(
      await db.sql.selectFrom('jobs').selectAll().where('kind', '=', 'wait_timeout').execute(),
    ).toHaveLength(1);
  });
  it('a terminal prompt failure closes the wait and fails the run', async () => {
    fake.script('sendPrivateReply', windowClosed());
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    expect(
      await db.sql
        .selectFrom('waits')
        .select(['status', 'end_reason'])
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'expired', end_reason: 'window_closed' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'window_closed' });
  });
  it('a retry with no DM window fails without sending', async () => {
    await db.sql
      .updateTable('jobs')
      .set({ status: 'done', finished_at: NOW })
      .where('id', '=', job.id)
      .execute();
    const retry = await retryJob();
    await createSendRetryPromptHandler(deps())({
      job: retry,
      body: { waitId, invalidCount: 1 },
      signal,
      clock,
      log,
    });
    expect(fake.calls).toHaveLength(0);
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select(['channel', 'error_class'])
        .where('send_key', '=', `retry:${waitId}:1`)
        .executeTakeFirstOrThrow(),
    ).toEqual({ channel: 'dm', error_class: 'window_closed' });
  });
  it('a timeout ends an open wait and leaves a closed wait unchanged', async () => {
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    clock.advance(86400000);
    const timeout = await claimJob();
    await createWaitTimeoutHandler(deps())({ job: timeout, body: { waitId }, signal, clock, log });
    expect(
      await db.sql
        .selectFrom('waits')
        .select(['status', 'end_reason'])
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'timed_out', end_reason: 'timed_out' });
    expect(
      await db.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'ended', end_reason: 'timed_out' });
  });
  it('a retry reconciles only its own key while the prompt is unknown', async () => {
    await unknownPrompt();
    await db.sql
      .updateTable('jobs')
      .set({ status: 'done', finished_at: NOW })
      .where('id', '=', job.id)
      .execute();
    await inbound();
    const retry = await retryJob();
    await createSendRetryPromptHandler(deps())({
      job: retry,
      body: { waitId, invalidCount: 1 },
      signal,
      clock,
      log,
    });
    expect(fake.calls.some((call) => call.method === 'sendMessage')).toBe(true);
    expect(
      (
        await db.sql
          .selectFrom('step_executions')
          .select('status')
          .where('send_key', '=', job.dedupeKey as string)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('unknown');
  });
  it('reconciles its own latest unknown attempt', async () => {
    await unknownPrompt();
    await db.sql
      .updateTable('jobs')
      .set({ status: 'done', finished_at: NOW })
      .where('id', '=', job.id)
      .execute();
    await inbound();
    const retry = await retryJob();
    const retryAttemptId = randomUUID();
    const retryKey = `retry:${waitId}:1`;
    const retryText = "That doesn't look like an email, try again?";
    await withTx(db.db, async (tx) => {
      await insertInFlight(tx, {
        id: retryAttemptId,
        runId,
        stepId: 'ask',
        cursorSeq: 1,
        sendKey: retryKey,
        attempt: 1,
        channel: 'dm',
        renderedTextHash: textHash(retryText),
        now: NOW,
      });
      await finishAttempt(tx, {
        id: retryAttemptId,
        status: 'unknown',
        errorClass: 'ambiguous',
        now: NOW,
      });
      await insertEcho(tx, {
        id: randomUUID(),
        mid: 'retry-echo',
        accountId: 'account',
        recipientIgsid: 'person',
        textHash: textHash(retryText),
        sentAt: NOW,
      });
    });
    const waitBefore = await db.sql
      .selectFrom('waits')
      .selectAll()
      .where('id', '=', waitId)
      .executeTakeFirstOrThrow();
    await createSendRetryPromptHandler(deps())({
      job: retry,
      body: { waitId, invalidCount: 1 },
      signal,
      clock,
      log,
    });
    expect(fake.calls).toHaveLength(0);
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select(['id', 'status', 'external_id'])
        .where('send_key', '=', retryKey)
        .execute(),
    ).toEqual([{ id: retryAttemptId, status: 'succeeded', external_id: 'retry-echo' }]);
    expect(
      await db.sql
        .selectFrom('step_executions')
        .select('status')
        .where('send_key', '=', job.dedupeKey as string)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'unknown' });
    expect(
      await db.sql
        .selectFrom('outbound_echoes')
        .select('claimed_by_step_execution_id')
        .where('mid', '=', 'retry-echo')
        .executeTakeFirstOrThrow(),
    ).toEqual({ claimed_by_step_execution_id: retryAttemptId });
    expect(
      await db.sql
        .selectFrom('waits')
        .selectAll()
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual(waitBefore);
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('status')
        .where('id', '=', retry.id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'done' });
  });
  it('a timeout for a closed wait is a no-op', async () => {
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    await db.sql
      .updateTable('waits')
      .set({ status: 'cancelled', end_reason: 'cancelled' })
      .where('id', '=', waitId)
      .execute();
    clock.advance(86400000);
    const timeout = await claimJob();
    await createWaitTimeoutHandler(deps())({ job: timeout, body: { waitId }, signal, clock, log });
    expect(
      (
        await db.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', waitId)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('cancelled');
    expect(
      (
        await db.sql
          .selectFrom('runs')
          .select('status')
          .where('id', '=', runId)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('active');
  });

  it('a timeout promotes the next queued wait', async () => {
    const source = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', runId)
      .executeTakeFirstOrThrow();
    const secondId = randomUUID();
    const queuedId = await withTx(db.db, async (tx) => {
      const second = await insertRun(tx, {
        id: secondId,
        automationId: source.automation_id,
        automationVersionId: source.automation_version_id,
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
      if (second === null) throw new Error('missing second run');
      const result = await openOrQueueWait(tx, {
        run: second,
        stepId: 'ask',
        promptKind: 'private_reply',
        now: NOW,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
      if (result.outcome !== 'queued') throw new Error('wait was not queued');
      return result.wait.id;
    });
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    clock.advance(86400000);
    const timeout = await claimJob();
    await createWaitTimeoutHandler(deps())({ job: timeout, body: { waitId }, signal, clock, log });
    expect(
      (
        await db.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', queuedId)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('open');
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('dedupe_key')
        .where('dedupe_key', '=', `prompt:${queuedId}`)
        .executeTakeFirst(),
    ).toBeDefined();
  });
  it('a bad stored definition releases the prompt and records an alert', async () => {
    const run = await db.sql
      .selectFrom('runs')
      .select('automation_version_id')
      .where('id', '=', runId)
      .executeTakeFirstOrThrow();
    await db.sql
      .updateTable('automation_versions')
      .set({ definition: JSON.stringify({ schemaVersion: 2 }) })
      .where('id', '=', run.automation_version_id)
      .execute();
    const before = (await metrics.definitionReparseFailuresTotal.get()).values[0]?.value ?? 0;
    const errorLog = vi.spyOn(log, 'error');
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select(['status', 'attempts', 'run_at'])
        .where('id', '=', job.id)
        .executeTakeFirstOrThrow(),
    ).toMatchObject({ status: 'queued', attempts: 0, run_at: new Date(NOW.getTime() + 300000) });
    expect((await metrics.definitionReparseFailuresTotal.get()).values[0]?.value).toBe(before + 1);
    expect(errorLog).toHaveBeenCalledWith(
      expect.objectContaining({ versionId: run.automation_version_id, jobId: job.id }),
      'stored definition failed reparse',
    );
    errorLog.mockRestore();
    expect(fake.calls).toHaveLength(0);
  });
  it('an exhausted ambiguous prompt starts the timeout without another send', async () => {
    await unknownPrompt();
    const id = randomUUID();
    await withTx(db.db, async (tx) => {
      if (job.dedupeKey === null) throw new Error('missing key');
      await insertInFlight(tx, {
        id,
        runId,
        stepId: 'ask',
        cursorSeq: 1,
        sendKey: job.dedupeKey,
        attempt: 2,
        channel: 'private_reply',
        renderedTextHash: textHash("What's your email?"),
        now: new Date(NOW.getTime() + 10000),
      });
      await finishAttempt(tx, {
        id,
        status: 'unknown',
        errorClass: 'ambiguous',
        now: new Date(NOW.getTime() + 10000),
      });
      const unrelated = randomUUID();
      await insertInFlight(tx, {
        id: unrelated,
        runId,
        stepId: 'ask',
        cursorSeq: 1,
        sendKey: `retry:${waitId}:1`,
        attempt: 1,
        channel: 'dm',
        renderedTextHash: textHash('unrelated'),
        now: new Date(NOW.getTime() - 60000),
      });
      await finishAttempt(tx, {
        id: unrelated,
        status: 'unknown',
        errorClass: 'ambiguous',
        now: NOW,
      });
    });
    clock.advance(25 * 3600000);
    await db.sql
      .updateTable('jobs')
      .set({ lease_until: new Date(clock.now().getTime() + 60000) })
      .where('id', '=', job.id)
      .execute();
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    expect(fake.calls).toHaveLength(0);
    expect(
      (
        await db.sql
          .selectFrom('waits')
          .select('prompt_sent_at')
          .where('id', '=', waitId)
          .executeTakeFirstOrThrow()
      ).prompt_sent_at,
    ).toEqual(NOW);
    const timeouts = await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('kind', '=', 'wait_timeout')
      .execute();
    expect(timeouts).toHaveLength(1);
    expect(timeouts[0]).toMatchObject({
      run_at: new Date(NOW.getTime() + 86400000),
      created_at: clock.now(),
    });
    const timeoutJob = await claimJob();
    expect(timeoutJob.kind).toBe('wait_timeout');
    await createWaitTimeoutHandler(deps())({
      job: timeoutJob,
      body: { waitId },
      signal,
      clock,
      log,
    });
    expect(
      await db.sql
        .selectFrom('waits')
        .select('status')
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'timed_out' });
  });
  it('a delayed DM echo starts the timeout from the original attempt', async () => {
    await db.sql.updateTable('waits').set({ prompt_kind: 'dm' }).where('id', '=', waitId).execute();
    await unknownPrompt('dm');
    await withTx(db.db, async (tx) => {
      if (job.dedupeKey === null) throw new Error('missing send key');
      const later = randomUUID();
      await insertInFlight(tx, {
        id: later,
        runId,
        stepId: 'ask',
        cursorSeq: 1,
        sendKey: job.dedupeKey,
        attempt: 2,
        channel: 'dm',
        renderedTextHash: textHash("What's your email?"),
        now: new Date(NOW.getTime() + 3000),
      });
      await finishAttempt(tx, {
        id: later,
        status: 'unknown',
        errorClass: 'ambiguous',
        now: new Date(NOW.getTime() + 3000),
      });
      const unrelated = randomUUID();
      await insertInFlight(tx, {
        id: unrelated,
        runId,
        stepId: 'ask',
        cursorSeq: 1,
        sendKey: `retry:${waitId}:1`,
        attempt: 1,
        channel: 'dm',
        renderedTextHash: textHash('unrelated'),
        now: new Date(NOW.getTime() - 60000),
      });
      await finishAttempt(tx, {
        id: unrelated,
        status: 'unknown',
        errorClass: 'ambiguous',
        now: NOW,
      });
    });
    await withTx(db.db, (tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        mid: 'echo-1',
        accountId: 'account',
        recipientIgsid: 'person',
        textHash: textHash("What's your email?"),
        sentAt: NOW,
      }),
    );
    clock.advance(10000);
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    expect(fake.calls).toHaveLength(0);
    const wait = await db.sql
      .selectFrom('waits')
      .select(['prompt_sent_at', 'timeout_at'])
      .where('id', '=', waitId)
      .executeTakeFirstOrThrow();
    expect(wait).toEqual({ prompt_sent_at: NOW, timeout_at: new Date(NOW.getTime() + 86400000) });
    expect(
      await db.sql.selectFrom('jobs').selectAll().where('kind', '=', 'wait_timeout').execute(),
    ).toHaveLength(1);
  });
  it('a closed wait drops a prompt without sending', async () => {
    await db.sql
      .updateTable('waits')
      .set({ status: 'cancelled', end_reason: 'cancelled' })
      .where('id', '=', waitId)
      .execute();
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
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
  it('a wait closed while the run is read drops the prompt', async () => {
    let entered: (() => void) | undefined;
    let proceed: (() => void) | undefined;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      proceed = resolve;
    });
    const original = runRepo.getRun;
    const spy = vi.spyOn(runRepo, 'getRun').mockImplementationOnce(async (...args) => {
      entered?.();
      await gate;
      return original(...args);
    });
    try {
      const pending = createSendPromptHandler(deps())({
        job,
        body: { waitId },
        signal,
        clock,
        log,
      });
      await started;
      await db.sql
        .updateTable('waits')
        .set({ status: 'satisfied', end_reason: 'answered' })
        .where('id', '=', waitId)
        .execute();
      await db.sql
        .updateTable('runs')
        .set({ cursor: 2, cursor_seq: 2, version: 1 })
        .where('id', '=', runId)
        .execute();
      proceed?.();
      await pending;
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
    } finally {
      spy.mockRestore();
    }
  });
  it('rolls back timeout and promotion when lease expires while the run is locked', async () => {
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    clock.advance(86400000);
    const timeout = await claimJob();
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [runId]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = createWaitTimeoutHandler(deps())({
        job: timeout,
        body: { waitId },
        signal,
        clock,
        log,
      });
      await vi.waitFor(async () => {
        const result = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(result.rows[0]?.blocked).toBe(true);
      });
      clock.advance(61000);
      await blocker.query('COMMIT');
      await pending;
      expect(
        (
          await db.sql
            .selectFrom('waits')
            .select('status')
            .where('id', '=', waitId)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('open');
      expect(
        (
          await db.sql
            .selectFrom('runs')
            .select('status')
            .where('id', '=', runId)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('active');
      expect(
        (
          await db.sql
            .selectFrom('jobs')
            .select('status')
            .where('id', '=', timeout.id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('running');
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });

  it('a timeout starts at actual prompt delivery rather than attempt start', async () => {
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    const send = fake.gateway.sendPrivateReply.bind(fake.gateway);
    const spy = vi.spyOn(fake.gateway, 'sendPrivateReply').mockImplementation(async (...args) => {
      const result = await send(...args);
      clock.advance(5000);
      return result;
    });
    try {
      await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
      const row = await db.sql
        .selectFrom('waits')
        .select(['prompt_sent_at', 'timeout_at'])
        .where('id', '=', waitId)
        .executeTakeFirstOrThrow();
      expect(row).toEqual({
        prompt_sent_at: new Date(NOW.getTime() + 5000),
        timeout_at: new Date(NOW.getTime() + 86405000),
      });
      expect(
        (
          await db.sql
            .selectFrom('step_executions')
            .select('started_at')
            .where('send_key', '=', job.dedupeKey as string)
            .executeTakeFirstOrThrow()
        ).started_at,
      ).toEqual(NOW);
    } finally {
      spy.mockRestore();
    }
  });
  it.each(['permanent', 'expired'] as const)(
    'a %s prompt failure closes and promotes the next wait',
    async (failure) => {
      const source = await db.sql
        .selectFrom('runs')
        .selectAll()
        .where('id', '=', runId)
        .executeTakeFirstOrThrow();
      const next = await withTx(db.db, async (tx) => {
        const queuedRun = await insertRun(tx, {
          id: randomUUID(),
          automationId: source.automation_id,
          automationVersionId: source.automation_version_id,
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
        if (queuedRun === null) throw new Error('missing queued run');
        const opened = await openOrQueueWait(tx, {
          run: queuedRun,
          stepId: 'ask',
          promptKind: 'private_reply',
          now: NOW,
          queueCap: 3,
          post: new PostCommit(),
          log,
        });
        if (opened.outcome !== 'queued') throw new Error('not queued');
        return opened.wait.id;
      });
      if (failure === 'permanent') {
        fake.script('sendPrivateReply', code551());
        await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
      } else {
        const post = new PostCommit();
        await withTx(db.db, (tx) =>
          failPrompt(tx, {
            waitId,
            errorClass: 'expired',
            now: NOW,
            clock,
            promotion: config.promotion,
            post,
            log,
          }),
        );
        post.flush();
      }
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
      expect(
        (
          await db.sql
            .selectFrom('waits')
            .select('status')
            .where('id', '=', next)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('open');
    },
  );
  it('checks the queued send window after waiting for the current run lock', async () => {
    const source = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', runId)
      .executeTakeFirstOrThrow();
    const queuedId = await withTx(db.db, async (tx) => {
      const queuedRun = await insertRun(tx, {
        id: randomUUID(),
        automationId: source.automation_id,
        automationVersionId: source.automation_version_id,
        platform: 'instagram',
        accountId: 'account',
        triggerCommentId: 'old-comment',
        triggerParentCommentId: null,
        postId: 'post',
        contactIgsid: 'person',
        triggerAuthorId: 'person',
        triggerCommentAt: new Date(NOW.getTime() + 86400000 - 7 * 86400000 + 7000),
        triggerKey: 'old-trigger',
        onceKey: null,
        now: NOW,
      });
      if (queuedRun === null) throw new Error('missing queued run');
      const opened = await openOrQueueWait(tx, {
        run: queuedRun,
        stepId: 'ask',
        promptKind: 'private_reply',
        now: NOW,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
      if (opened.outcome !== 'queued') throw new Error('not queued');
      return opened.wait.id;
    });
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    clock.advance(86400000);
    const timeout = await claimJob();
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [runId]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = createWaitTimeoutHandler(deps())({
        job: timeout,
        body: { waitId },
        signal,
        clock,
        log,
      });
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
          .where('id', '=', queuedId)
          .executeTakeFirstOrThrow(),
      ).toEqual({ status: 'expired', end_reason: 'window_guard' });
      expect(
        await db.sql
          .selectFrom('jobs')
          .select('id')
          .where('dedupe_key', '=', `prompt:${queuedId}`)
          .executeTakeFirst(),
      ).toBeUndefined();
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });

  it.each(['wait', 'run'] as const)(
    'checks the queued window after waiting for the candidate %s row',
    async (blockedRow) => {
      const source = await db.sql
        .selectFrom('runs')
        .selectAll()
        .where('id', '=', runId)
        .executeTakeFirstOrThrow();
      const queuedRunId = randomUUID();
      const queuedId = await withTx(db.db, async (tx) => {
        const queuedRun = await insertRun(tx, {
          id: queuedRunId,
          automationId: source.automation_id,
          automationVersionId: source.automation_version_id,
          platform: 'instagram',
          accountId: 'account',
          triggerCommentId: 'old-comment',
          triggerParentCommentId: null,
          postId: 'post',
          contactIgsid: 'person',
          triggerAuthorId: 'person',
          triggerCommentAt: new Date(NOW.getTime() + 86400000 - 7 * 86400000 + 7000),
          triggerKey: 'old-trigger',
          onceKey: null,
          now: NOW,
        });
        if (queuedRun === null) throw new Error('missing queued run');
        const opened = await openOrQueueWait(tx, {
          run: queuedRun,
          stepId: 'ask',
          promptKind: 'private_reply',
          now: NOW,
          queueCap: 3,
          post: new PostCommit(),
          log,
        });
        if (opened.outcome !== 'queued') throw new Error('not queued');
        return opened.wait.id;
      });
      fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
      await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
      clock.advance(86400000);
      const timeout = await claimJob();
      const blocker = await db.pool.connect();
      try {
        await blocker.query('BEGIN');
        if (blockedRow === 'wait')
          await blocker.query('SELECT id FROM waits WHERE id = $1 FOR UPDATE', [queuedId]);
        else await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [queuedRunId]);
        const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
          ?.pid;
        if (pid === undefined) throw new Error('missing blocker pid');
        const pending = createWaitTimeoutHandler(deps())({
          job: timeout,
          body: { waitId },
          signal,
          clock,
          log,
        });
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
            .where('id', '=', queuedId)
            .executeTakeFirstOrThrow(),
        ).toEqual({ status: 'expired', end_reason: 'window_guard' });
        expect(
          await db.sql
            .selectFrom('jobs')
            .select('id')
            .where('dedupe_key', '=', `prompt:${queuedId}`)
            .executeTakeFirst(),
        ).toBeUndefined();
      } finally {
        await blocker.query('ROLLBACK');
        blocker.release();
      }
    },
  );
  it('does not promote a queued wait whose run is cancelled while its row is locked', async () => {
    const source = await db.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', runId)
      .executeTakeFirstOrThrow();
    const queuedRunId = randomUUID();
    const queuedId = await withTx(db.db, async (tx) => {
      const queuedRun = await insertRun(tx, {
        id: queuedRunId,
        automationId: source.automation_id,
        automationVersionId: source.automation_version_id,
        platform: 'instagram',
        accountId: 'account',
        triggerCommentId: 'next-comment',
        triggerParentCommentId: null,
        postId: 'post',
        contactIgsid: 'person',
        triggerAuthorId: 'person',
        triggerCommentAt: NOW,
        triggerKey: 'next-trigger',
        onceKey: null,
        now: NOW,
      });
      if (queuedRun === null) throw new Error('missing queued run');
      const opened = await openOrQueueWait(tx, {
        run: queuedRun,
        stepId: 'ask',
        promptKind: 'private_reply',
        now: NOW,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
      if (opened.outcome !== 'queued') throw new Error('not queued');
      return opened.wait.id;
    });
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing', timestamp: NOW });
    await createSendPromptHandler(deps())({ job, body: { waitId }, signal, clock, log });
    clock.advance(86400000);
    const timeout = await claimJob();
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [queuedRunId]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = createWaitTimeoutHandler(deps())({
        job: timeout,
        body: { waitId },
        signal,
        clock,
        log,
      });
      await vi.waitFor(async () => {
        const result = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(result.rows[0]?.blocked).toBe(true);
      });
      await blocker.query(
        "UPDATE runs SET status = 'cancelled', end_reason = 'cancelled', ended_at = $2, version = version + 1 WHERE id = $1",
        [queuedRunId, clock.now()],
      );
      await blocker.query('COMMIT');
      await pending;
      expect(
        (
          await db.sql
            .selectFrom('waits')
            .select('status')
            .where('id', '=', queuedId)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('queued');
      expect(
        await db.sql
          .selectFrom('jobs')
          .select('id')
          .where('dedupe_key', '=', `prompt:${queuedId}`)
          .executeTakeFirst(),
      ).toBeUndefined();
      expect(
        (
          await db.sql
            .selectFrom('runs')
            .select('status')
            .where('id', '=', queuedRunId)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('cancelled');
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });

  it.each(['success', 'terminal'] as const)(
    'rolls back a %s result when lease expires during its wait callback',
    async (outcome) => {
      fake.comments.add({ id: 'comment', authorId: 'recipient', text: 'pricing', timestamp: NOW });
      if (outcome === 'terminal') fake.script('sendPrivateReply', code551());
      const entered = Promise.withResolvers<void>();
      const resume = Promise.withResolvers<void>();
      const send = fake.gateway.sendPrivateReply.bind(fake.gateway);
      const spy = vi.spyOn(fake.gateway, 'sendPrivateReply').mockImplementation(async (...args) => {
        entered.resolve();
        await resume.promise;
        return send(...args);
      });
      const blocker = await db.pool.connect();
      try {
        const pending = createSendPromptHandler(deps())({
          job,
          body: { waitId },
          signal,
          clock,
          log,
        });
        await entered.promise;
        await blocker.query('BEGIN');
        await blocker.query(
          "SELECT pg_advisory_xact_lock(hashtextextended('instagram:account:person', 0))",
        );
        const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
          ?.pid;
        if (pid === undefined) throw new Error('missing blocker pid');
        resume.resolve();
        await vi.waitFor(async () => {
          const result = await db.pool.query<{ blocked: boolean }>(
            'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
            [pid],
          );
          expect(result.rows[0]?.blocked).toBe(true);
        });
        clock.advance(61000);
        await blocker.query('COMMIT');
        await pending;
        expect(
          await db.sql
            .selectFrom('waits')
            .select(['status', 'prompt_sent_at', 'contact_igsid'])
            .where('id', '=', waitId)
            .executeTakeFirstOrThrow(),
        ).toEqual({ status: 'open', prompt_sent_at: null, contact_igsid: 'person' });
        expect(
          (
            await db.sql
              .selectFrom('runs')
              .select('status')
              .where('id', '=', runId)
              .executeTakeFirstOrThrow()
          ).status,
        ).toBe('active');
        expect(
          (
            await db.sql
              .selectFrom('jobs')
              .select('status')
              .where('id', '=', job.id)
              .executeTakeFirstOrThrow()
          ).status,
        ).toBe('running');
        expect(
          (
            await db.sql
              .selectFrom('step_executions')
              .select('status')
              .where('send_key', '=', job.dedupeKey as string)
              .executeTakeFirstOrThrow()
          ).status,
        ).toBe('in_flight');
      } finally {
        resume.resolve();
        await blocker.query('ROLLBACK');
        blocker.release();
        spy.mockRestore();
      }
    },
  );

  it('rolls back reconciled delivery when its wait update outlasts the lease', async () => {
    await unknownPrompt();
    const second = randomUUID();
    await withTx(db.db, async (tx) => {
      if (job.dedupeKey === null) throw new Error('missing key');
      await insertInFlight(tx, {
        id: second,
        runId,
        stepId: 'ask',
        cursorSeq: 1,
        sendKey: job.dedupeKey,
        attempt: 2,
        channel: 'private_reply',
        renderedTextHash: textHash("What's your email?"),
        now: NOW,
      });
      await finishAttempt(tx, { id: second, status: 'unknown', errorClass: 'ambiguous', now: NOW });
    });
    const before =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'private_reply',
      )?.value ?? 0;
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM waits WHERE id = $1 FOR UPDATE', [waitId]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = createSendPromptHandler(deps())({
        job,
        body: { waitId },
        signal,
        clock,
        log,
      });
      await vi.waitFor(async () => {
        const result = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(result.rows[0]?.blocked).toBe(true);
      });
      clock.advance(61000);
      await blocker.query('COMMIT');
      await pending;
      expect(
        (
          await db.sql
            .selectFrom('waits')
            .select('prompt_sent_at')
            .where('id', '=', waitId)
            .executeTakeFirstOrThrow()
        ).prompt_sent_at,
      ).toBeNull();
      expect(
        (
          await db.sql
            .selectFrom('jobs')
            .select('status')
            .where('id', '=', job.id)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('running');
      expect(
        await db.sql.selectFrom('jobs').select('id').where('kind', '=', 'wait_timeout').execute(),
      ).toHaveLength(0);
      expect(
        (await metrics.sendUnknownDeliveredTotal.get()).values.find(
          (v) => v.labels['channel'] === 'private_reply',
        )?.value ?? 0,
      ).toBe(before);
      expect(fake.calls).toHaveLength(0);
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });
});
