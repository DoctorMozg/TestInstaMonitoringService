import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { upsertAccountOnPublish } from '#db/accounts';
import { createAutomation } from '#db/automations';
import { withTx } from '#db/connection';
import { upsertInboundContact } from '#db/contacts';
import { insertRun, type RunRecord } from '#db/runs';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { enqueue } from '#jobs/enqueue';
import { createFakePlatform, type FakePlatform } from '#platform/fake/fake-platform';
import {
  timeoutAfterSend,
  code1357046,
  code2,
  readError,
  alreadyReplied,
} from '#platform/fake/scenarios';
import type { ClaimedJob } from '#jobs/port';
import type { EngineConfig, SendDeps, SendRequest, PurposeHandlers } from './send.ts';
import { sendWithReconcile } from './reconcile.ts';
import { insertInFlight } from '#db/step-executions';
import { insertEcho } from '#db/outbound-echoes';
import { insertWait, closeWaitCas } from '#db/waits';
import * as userLock from '#waits/user-lock';
import { RestartTransaction } from '#waits/user-lock';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { rebindOnPromptSuccess } from '#waits/rebind';
import type { PlatformGateway } from '#platform/port/gateway';
import { textHash } from '#shared/text';

const NOW = new Date('2026-01-01T00:00:00Z');
const log = pino({ enabled: false });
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
let handlers: PurposeHandlers;
let onSuccess: ReturnType<typeof vi.fn<PurposeHandlers['onSuccess']>>;
let onTerminalFailure: ReturnType<typeof vi.fn<PurposeHandlers['onTerminalFailure']>>;
const signal = new AbortController().signal;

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
  onSuccess = vi.fn<PurposeHandlers['onSuccess']>(async () => {});
  onTerminalFailure = vi.fn<PurposeHandlers['onTerminalFailure']>(async () => {});
  handlers = { onSuccess, onTerminalFailure };
  const automationId = randomUUID();
  const versionId = randomUUID();
  const definition: unknown = JSON.parse(
    readFileSync(
      new URL('../../tests/fixtures/definitions/reference-flow.json', import.meta.url),
      'utf8',
    ),
  );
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
  const [claimed] = await claim(db.db, {
    hooks: testDeadHooks,
    now: NOW,
    limit: 1,
    leaseMs: 60000,
    log,
  });
  if (claimed === undefined) throw new Error('job missing');
  const activated = await withTx(db.db, (tx) => activate(tx, claimed, clock, signal));
  if (activated.status !== 'activated') throw new Error('activation failed');
  job = { ...claimed, attempts: activated.attempts };
});
function deps(): SendDeps {
  return { hooks: testDeadHooks, db: db.db, clock, log, gateway: fake.gateway, config };
}
function request(): SendRequest {
  return {
    job,
    signal,
    purpose: 'step',
    run,
    stepId: 'ack',
    cursorSeq: 0,
    channel: 'public_reply',
    text: 'Sent!',
  };
}
async function rows() {
  return {
    job: await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('id', '=', job.id)
      .executeTakeFirstOrThrow(),
    attempts: await db.sql
      .selectFrom('step_executions')
      .selectAll()
      .where('run_id', '=', run.id)
      .execute(),
  };
}

async function inbound(igsid = 'person'): Promise<void> {
  await withTx(db.db, (tx) =>
    upsertInboundContact(tx, {
      id: randomUUID(),
      key: { platform: 'instagram', accountId: 'account', igsid },
      lastInboundAt: NOW,
    }),
  );
}

async function seedAttempt(
  channel: 'dm' | 'private_reply' | 'public_reply',
  attempt = 1,
  text = 'hello',
): Promise<string> {
  const id = randomUUID();
  await withTx(db.db, (tx) =>
    insertInFlight(tx, {
      id,
      runId: run.id,
      stepId: 'ack',
      cursorSeq: 0,
      sendKey: job.dedupeKey as string,
      attempt,
      channel,
      renderedTextHash: textHash(text),
      now: NOW,
    }),
  );
  return id;
}

async function reclaim(advanceMs: number): Promise<ClaimedJob> {
  clock.advance(advanceMs);
  const [claimed] = await claim(db.db, {
    hooks: testDeadHooks,
    now: clock.now(),
    limit: 1,
    leaseMs: 60000,
    log,
  });
  if (claimed === undefined) throw new Error('reclaimed job missing');
  const activated = await withTx(db.db, (tx) => activate(tx, claimed, clock, signal));
  if (activated.status !== 'activated') throw new Error('activation failed');
  return { ...claimed, attempts: activated.attempts };
}

describe('ADR-0005 ambiguous sends', () => {
  it('defers an ambiguous send while cancellation is pending', async () => {
    await seedAttempt('dm');
    const cutoff = new Date(NOW.getTime() + 1000);
    await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'cancel_runs',
        body: {
          automationVersionId: run.automationVersionId,
          requestId: 'cancel',
          requestedAt: cutoff.toISOString(),
        },
        dedupeKey: `cancel:${run.automationVersionId}:cancel`,
        accountId: 'account',
        envelope: { accountId: 'account' },
        runAt: NOW,
        now: NOW,
      }),
    );
    await sendWithReconcile(deps(), { ...request(), channel: 'dm', text: 'hello' }, handlers);
    const state = await rows();
    expect(state.job).toMatchObject({ status: 'queued', attempts: 0 });
    expect(state.attempts[0]?.status).toBe('in_flight');
    expect(fake.calls).toHaveLength(0);
    expect(onSuccess).not.toHaveBeenCalled();
  });
  it('reconciles an in-flight DM using its matching echo', async () => {
    const req = { ...request(), channel: 'dm' as const, text: 'hello' };
    const attemptId = randomUUID();
    await withTx(db.db, async (tx) => {
      await insertInFlight(tx, {
        id: attemptId,
        runId: run.id,
        stepId: req.stepId,
        cursorSeq: req.cursorSeq,
        sendKey: job.dedupeKey as string,
        attempt: 1,
        channel: 'dm',
        renderedTextHash: textHash(req.text),
        now: NOW,
      });
      await insertEcho(tx, {
        id: randomUUID(),
        mid: 'mid-1',
        accountId: 'account',
        recipientIgsid: 'person',
        textHash: textHash(req.text),
        sentAt: NOW,
      });
    });
    await sendWithReconcile(deps(), req, handlers);
    expect(fake.calls).toHaveLength(0);
    expect((await rows()).attempts[0]).toMatchObject({ status: 'succeeded', external_id: 'mid-1' });
    expect(onSuccess).toHaveBeenCalledOnce();
  });
  it('an ambiguous DM without echo is sent at most twice then treated as delivered', async () => {
    await inbound();
    fake.script(
      'sendMessage',
      timeoutAfterSend({ landed: true, echo: 'withhold' }),
      timeoutAfterSend({ landed: true, echo: 'withhold' }),
    );
    const req = { ...request(), channel: 'dm' as const, text: 'hello' };
    await sendWithReconcile(deps(), req, handlers);
    const second = await reclaim(60000);
    await sendWithReconcile(deps(), { ...req, job: second }, handlers);
    const third = await reclaim(60000);
    await sendWithReconcile(deps(), { ...req, job: third }, handlers);
    expect(fake.calls.filter((call) => call.method === 'sendMessage')).toHaveLength(2);
    expect((await rows()).attempts.map((row) => row.status)).toEqual(['unknown', 'unknown']);
    expect(onSuccess).toHaveBeenCalledOnce();
    expect(onSuccess.mock.calls[0]?.[1]).toMatchObject({ deliveredUnknown: true });
  });

  it("another lead's identical echo does not satisfy this send", async () => {
    await inbound();
    await seedAttempt('dm');
    await withTx(db.db, (tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        mid: 'other-mid',
        accountId: 'account',
        recipientIgsid: 'other',
        textHash: textHash('hello'),
        sentAt: NOW,
      }),
    );
    await sendWithReconcile(deps(), { ...request(), channel: 'dm', text: 'hello' }, handlers);
    expect(fake.calls.filter((call) => call.method === 'sendMessage')).toHaveLength(1);
    expect((await rows()).attempts).toHaveLength(2);
  });

  it.each([1, 2])('code %s reconciles an echo before another DM', async (codeNumber) => {
    await inbound();
    fake.script(
      'sendMessage',
      codeNumber === 1
        ? code1357046({ landed: true, echo: 'withhold' })
        : code2({ landed: true, echo: 'withhold' }),
    );
    const req = { ...request(), channel: 'dm' as const, text: 'hello' };
    await sendWithReconcile(deps(), req, handlers);
    await withTx(db.db, (tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        mid: 'landed',
        accountId: 'account',
        recipientIgsid: 'person',
        textHash: textHash('hello'),
        sentAt: NOW,
      }),
    );
    const next = await reclaim(60000);
    await sendWithReconcile(deps(), { ...req, job: next }, handlers);
    expect(fake.calls.filter((call) => call.method === 'sendMessage')).toHaveLength(1);
    expect((await rows()).attempts[0]).toMatchObject({
      status: 'succeeded',
      external_id: 'landed',
    });
  });

  it('reply read targets the top-level comment and pages within skew', async () => {
    await seedAttempt('public_reply');
    await db.sql
      .updateTable('runs')
      .set({ trigger_parent_comment_id: 'parent' })
      .where('id', '=', run.id)
      .execute();
    fake = createFakePlatform({ clock, pageSize: 1 });
    fake.comments.add({ id: 'parent', authorId: 'someone', text: 'parent', timestamp: NOW });
    fake.comments.add({
      id: 'r1',
      authorId: 'other',
      text: 'hello',
      parentId: 'parent',
      timestamp: NOW,
    });
    fake.comments.add({
      id: 'r2',
      authorId: 'account',
      text: '  hello  ',
      parentId: 'parent',
      timestamp: new Date(NOW.getTime() - 5000),
    });
    await sendWithReconcile(deps(), { ...request(), text: 'hello' }, handlers);
    expect(fake.calls[0]).toMatchObject({
      method: 'listCommentReplies',
      input: { commentId: 'parent' },
      pages: 2,
    });
    expect((await rows()).attempts[0]).toMatchObject({ status: 'succeeded', external_id: 'r2' });
  });

  it('reply with no evidence stays unknown and advances without retrying the reply', async () => {
    await seedAttempt('public_reply');
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing' });
    await sendWithReconcile(deps(), { ...request(), text: 'hello' }, handlers);
    expect(fake.calls.map((call) => call.method)).toEqual(['listCommentReplies']);
    expect((await rows()).attempts[0]?.status).toBe('unknown');
    expect(onSuccess.mock.calls[0]?.[1]).toMatchObject({ deliveredUnknown: true });
  });

  it('a reply read error retries only the read', async () => {
    await seedAttempt('public_reply');
    fake.script('listCommentReplies', readError());
    await sendWithReconcile(deps(), { ...request(), text: 'hello' }, handlers);
    expect(fake.calls.map((call) => call.method)).toEqual(['listCommentReplies']);
    expect((await rows()).job).toMatchObject({
      status: 'queued',
      run_at: new Date(NOW.getTime() + config.ambiguousReplyDelayMs),
    });
    expect((await rows()).attempts[0]?.status).toBe('unknown');
    expect(onSuccess).not.toHaveBeenCalled();
  });

  it('a stalled worker loses its lease and the replacement reconciles once', async () => {
    await inbound();
    fake.blockForever('sendMessage');
    const controller = new AbortController();
    const req = { ...request(), channel: 'dm' as const, text: 'hello' };
    const first = sendWithReconcile(
      { ...deps(), config: { ...config, adapterTimeoutMs: 20000 } },
      { ...req, signal: controller.signal },
      handlers,
    );
    await vi.waitFor(() => expect(fake.calls).toHaveLength(1));
    const next = await reclaim(60001);
    await sendWithReconcile(deps(), { ...req, job: next }, handlers);
    controller.abort();
    await first;
    expect(onSuccess).toHaveBeenCalledOnce();
    expect((await rows()).job.status).toBe('done');
    expect((await rows()).attempts.map((row) => row.status)).toEqual(['unknown', 'succeeded']);
  });

  it('a worker killed between in-flight and result enters the ambiguous path', async () => {
    await inbound();
    await seedAttempt('dm');
    await withTx(db.db, (tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        mid: 'recovered',
        accountId: 'account',
        recipientIgsid: 'person',
        textHash: textHash('hello'),
        sentAt: NOW,
      }),
    );
    const next = await reclaim(60001);
    await sendWithReconcile(
      deps(),
      { ...request(), job: next, channel: 'dm', text: 'hello' },
      handlers,
    );
    expect(fake.calls).toHaveLength(0);
    expect((await rows()).attempts[0]).toMatchObject({
      status: 'succeeded',
      external_id: 'recovered',
    });
    expect(onSuccess).toHaveBeenCalledOnce();
  });

  it('an ambiguous private reply retry classifies already replied as delivered', async () => {
    await seedAttempt('private_reply');
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing' });
    fake.script('sendPrivateReply', alreadyReplied());
    await sendWithReconcile(
      deps(),
      { ...request(), channel: 'private_reply', text: 'hello' },
      handlers,
    );
    expect(fake.calls[0]).toMatchObject({
      method: 'sendPrivateReply',
      input: { retryAfterAmbiguous: true },
    });
    expect((await rows()).attempts.map((row) => row.status)).toEqual(['unknown', 'succeeded']);
    expect(onSuccess.mock.calls[0]?.[1]).toMatchObject({ alreadyDone: true });
  });

  it('a failing success handler rolls back echo claim, attempt, and completion', async () => {
    await seedAttempt('dm');
    await withTx(db.db, (tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        mid: 'rollback',
        accountId: 'account',
        recipientIgsid: 'person',
        textHash: textHash('hello'),
        sentAt: NOW,
      }),
    );
    handlers.onSuccess = vi.fn<PurposeHandlers['onSuccess']>(async () => {
      throw new Error('handler failed');
    });
    await expect(
      sendWithReconcile(deps(), { ...request(), channel: 'dm', text: 'hello' }, handlers),
    ).rejects.toThrow('handler failed');
    expect((await rows()).attempts[0]?.status).toBe('in_flight');
    expect((await rows()).job.status).toBe('running');
    const echo = await db.sql
      .selectFrom('outbound_echoes')
      .selectAll()
      .where('mid', '=', 'rollback')
      .executeTakeFirstOrThrow();
    expect(echo.claimed_by_step_execution_id).toBeNull();
  });
  it('the two-send limit counts unknown attempts across a step, not a send key', async () => {
    await seedAttempt('dm');
    await withTx(db.db, async (tx) => {
      const otherId = randomUUID();
      await insertInFlight(tx, {
        id: otherId,
        runId: run.id,
        stepId: 'ack',
        cursorSeq: 0,
        sendKey: 'other-send-key',
        attempt: 1,
        channel: 'dm',
        renderedTextHash: textHash('hello'),
        now: NOW,
      });
    });
    await db.sql
      .updateTable('step_executions')
      .set({ status: 'unknown', finished_at: NOW })
      .where('send_key', '=', 'other-send-key')
      .execute();
    await sendWithReconcile(deps(), { ...request(), channel: 'dm', text: 'hello' }, handlers);
    expect(fake.calls).toHaveLength(0);
    expect(onSuccess.mock.calls[0]?.[1]).toMatchObject({ deliveredUnknown: true });
  });
  it('repeated rekeys defer a final activated attempt without charging it', async () => {
    const wait = await withTx(db.db, (tx) =>
      insertWait(tx, {
        id: randomUUID(),
        runId: run.id,
        stepId: 'ack',
        key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
        promptKind: 'dm',
        status: 'open',
        now: NOW,
      }),
    );
    await seedAttempt('dm');
    await db.sql
      .updateTable('jobs')
      .set({ attempts: 5, max_attempts: 5 })
      .where('id', '=', job.id)
      .execute();
    const spy = vi
      .spyOn(userLock, 'lockWaitKey')
      .mockRejectedValue(new RestartTransaction('rekey'));
    try {
      await sendWithReconcile(
        deps(),
        {
          ...request(),
          job: { ...job, attempts: 5 },
          purpose: 'retry_prompt',
          waitId: wait.id,
          channel: 'dm',
          text: 'hello',
        },
        handlers,
      );
      expect(spy).toHaveBeenCalledTimes(3);
      expect((await rows()).job).toMatchObject({
        status: 'queued',
        attempts: 4,
        run_at: new Date(NOW.getTime() + 5000),
      });
      expect((await rows()).attempts[0]?.status).toBe('in_flight');
      expect(fake.calls).toHaveLength(0);
    } finally {
      spy.mockRestore();
    }
  });

  it('the cap raises the DM unknown-delivered metric and error alert', async () => {
    await seedAttempt('dm', 1);
    await seedAttempt('dm', 2);
    await db.sql
      .updateTable('step_executions')
      .set({ status: 'unknown', finished_at: NOW })
      .where('run_id', '=', run.id)
      .execute();
    const before =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'dm',
      )?.value ?? 0;
    const logger = { ...log, error: vi.fn<typeof log.error>() };
    await sendWithReconcile(
      { ...deps(), log: logger },
      { ...request(), channel: 'dm', text: 'hello' },
      handlers,
    );
    const after =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'dm',
      )?.value ?? 0;
    expect(after - before).toBe(1);
    expect(logger.error).toHaveBeenCalledOnce();
    expect(onSuccess.mock.calls[0]?.[1]).toMatchObject({ deliveredUnknown: true });
  });

  it('a public reply without evidence does not increment unknown-delivered alerts', async () => {
    await seedAttempt('public_reply');
    const before =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'public_reply',
      )?.value ?? 0;
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing' });
    await sendWithReconcile(deps(), { ...request(), text: 'hello' }, handlers);
    const after =
      (await metrics.sendUnknownDeliveredTotal.get()).values.find(
        (v) => v.labels['channel'] === 'public_reply',
      )?.value ?? 0;
    expect(after).toBe(before);
  });

  it.each(['lease', 'attempt'] as const)(
    'discards a public reply result when its %s changes during the read',
    async (changed) => {
      const attemptId = await seedAttempt('public_reply');
      fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing' });
      fake.comments.add({
        id: 'found',
        authorId: 'account',
        text: 'hello',
        parentId: 'comment',
        timestamp: NOW,
      });
      let release: () => void = () => {
        throw new Error('not started');
      };
      let entered: () => void = () => {
        throw new Error('not started');
      };
      const waiting = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const gateway: PlatformGateway = {
        ...fake.gateway,
        listCommentReplies: async (input, abort) => {
          entered();
          await gate;
          return fake.gateway.listCommentReplies(input, abort);
        },
      };
      const pending = sendWithReconcile(
        { ...deps(), gateway },
        { ...request(), text: 'hello' },
        handlers,
      );
      await waiting;
      if (changed === 'lease')
        await db.sql
          .updateTable('jobs')
          .set({ lease_token: randomUUID() })
          .where('id', '=', job.id)
          .execute();
      else
        await db.sql
          .updateTable('step_executions')
          .set({ status: 'failed', finished_at: NOW })
          .where('id', '=', attemptId)
          .execute();
      release();
      await pending;
      expect((await rows()).job.status).toBe('running');
      expect(onSuccess).not.toHaveBeenCalled();
      expect((await rows()).attempts[0]?.status).toBe(changed === 'attempt' ? 'failed' : 'unknown');
    },
  );

  it.each(['prompt', 'retry_prompt'] as const)(
    'drops a %s when its actual wait has closed',
    async (purpose) => {
      const wait = await withTx(db.db, (tx) =>
        insertWait(tx, {
          id: randomUUID(),
          runId: run.id,
          stepId: 'ack',
          key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
          promptKind: 'dm',
          status: 'open',
          now: NOW,
        }),
      );
      await seedAttempt('dm');
      await withTx(db.db, (tx) =>
        closeWaitCas(tx, { id: wait.id, from: ['open'], to: 'cancelled', endReason: 'cancelled' }),
      );
      await sendWithReconcile(
        deps(),
        { ...request(), purpose, waitId: wait.id, channel: 'dm', text: 'hello' },
        handlers,
      );
      expect((await rows()).job.status).toBe('done');
      expect(onSuccess).not.toHaveBeenCalled();
      expect(fake.calls).toHaveLength(0);
    },
  );

  it.each(['prompt', 'retry_prompt'] as const)(
    'a rebound %s reconciles an echo for the fresh contact',
    async (purpose) => {
      const wait = await withTx(db.db, (tx) =>
        insertWait(tx, {
          id: randomUUID(),
          runId: run.id,
          stepId: 'ack',
          key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
          promptKind: 'dm',
          status: 'open',
          now: NOW,
        }),
      );
      await seedAttempt('dm');
      await withTx(db.db, async (tx) => {
        const result = await rebindOnPromptSuccess(tx, {
          wait,
          run,
          recipientId: 'rebound',
          now: NOW,
          post: new PostCommit(),
          log,
        });
        expect(result).toBe('rebound');
        await insertEcho(tx, {
          id: randomUUID(),
          mid: 'old-echo',
          accountId: 'account',
          recipientIgsid: 'person',
          textHash: textHash('hello'),
          sentAt: NOW,
        });
        await insertEcho(tx, {
          id: randomUUID(),
          mid: 'fresh-echo',
          accountId: 'account',
          recipientIgsid: 'rebound',
          textHash: textHash('hello'),
          sentAt: NOW,
        });
      });
      await sendWithReconcile(
        deps(),
        { ...request(), purpose, waitId: wait.id, channel: 'dm', text: 'hello' },
        handlers,
      );
      expect((await rows()).attempts[0]).toMatchObject({
        status: 'succeeded',
        external_id: 'fresh-echo',
      });
      expect(fake.calls).toHaveLength(0);
      expect(onSuccess).toHaveBeenCalledOnce();
    },
  );
});

describe('step run fences during reconciliation', () => {
  it('does not reconcile after its lease expires while waiting for the run lock', async () => {
    const attemptId = await seedAttempt('public_reply');
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [run.id]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = sendWithReconcile(deps(), request(), handlers);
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
      expect(fake.calls).toHaveLength(0);
      expect(
        (
          await db.sql
            .selectFrom('step_executions')
            .select('status')
            .where('id', '=', attemptId)
            .executeTakeFirstOrThrow()
        ).status,
      ).toBe('in_flight');
      expect((await rows()).job.status).toBe('running');
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });

  it.each(['cancel', 'advance'] as const)(
    'waits for a concurrent %s before deciding to reconcile',
    async (change) => {
      const attemptId = await seedAttempt('public_reply');
      const blocker = await db.pool.connect();
      try {
        await blocker.query('BEGIN');
        if (change === 'cancel') {
          await blocker.query(
            "UPDATE runs SET status = 'cancelled', end_reason = 'cancelled', ended_at = $2 WHERE id = $1",
            [run.id, NOW],
          );
        } else {
          await blocker.query(
            'UPDATE runs SET cursor = 1, cursor_seq = 1, version = 1 WHERE id = $1',
            [run.id],
          );
        }
        const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
          ?.pid;
        if (pid === undefined) throw new Error('missing blocker pid');
        const pending = sendWithReconcile(deps(), request(), handlers);
        await vi.waitFor(async () => {
          const waiters = await db.pool.query<{ blocked: boolean }>(
            'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
            [pid],
          );
          expect(waiters.rows[0]?.blocked).toBe(true);
        });
        await blocker.query('COMMIT');
        await pending;
        expect(fake.calls).toHaveLength(0);
        expect(
          (
            await db.sql
              .selectFrom('step_executions')
              .select('status')
              .where('id', '=', attemptId)
              .executeTakeFirstOrThrow()
          ).status,
        ).toBe('unknown');
        expect((await rows()).job.status).toBe('done');
        expect(onSuccess).not.toHaveBeenCalled();
      } finally {
        await blocker.query('ROLLBACK');
        blocker.release();
      }
    },
  );

  it.each(['cancel', 'advance'] as const)(
    'does not read or resend after the run %s',
    async (change) => {
      const attemptId = await seedAttempt('public_reply');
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
      await sendWithReconcile(deps(), request(), handlers);
      expect(fake.calls).toHaveLength(0);
      const attempt = await db.sql
        .selectFrom('step_executions')
        .selectAll()
        .where('id', '=', attemptId)
        .executeTakeFirstOrThrow();
      expect(attempt.status).toBe('unknown');
      expect((await rows()).job.status).toBe('done');
      expect(onSuccess).not.toHaveBeenCalled();
    },
  );
});
