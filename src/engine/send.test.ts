import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import {
  upsertAccountOnPublish,
  getAccount,
  pauseAccountUntil,
  pauseAppUntil,
  resume,
  apply1996,
} from '#db/accounts';
import { createAutomation } from '#db/automations';
import { withTx } from '#db/connection';
import { upsertInboundContact } from '#db/contacts';
import { setRunContact } from '#db/runs';
import { insertRun, type RunRecord } from '#db/runs';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { enqueue } from '#jobs/enqueue';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { openOrQueueWait } from '#waits/open-wait';
import { closeWait } from '#waits/closer';
import { rebindOnPromptSuccess } from '#waits/rebind';
import { RestartTransaction } from '#waits/user-lock';
import * as userLock from '#waits/user-lock';
import { createFakePlatform, type FakePlatform } from '#platform/fake/fake-platform';
import {
  beforeWrite,
  resetAfterSend,
  rateLimit,
  abuse613,
  unknown613,
  policyBlock368,
  rateLimit613,
  abuse1996,
  reauth190,
  usageAt90,
} from '#platform/fake/scenarios';
import type { ClaimedJob } from '#jobs/port';
import type { EngineConfig, SendDeps, SendRequest, PurposeHandlers } from './send.ts';
import { runAttempt } from './send.ts';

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

describe('ADR-0005 send attempt', () => {
  it('defers a send while its run is covered by a cancellation request', async () => {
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
    await runAttempt(deps(), request(), handlers);
    const result = await rows();
    expect(fake.calls).toHaveLength(0);
    expect(result.attempts).toHaveLength(0);
    expect(result.job.status).toBe('queued');
    expect(result.job.attempts).toBe(0);
  });
  it('rejects a private retry prompt before touching dependencies', async () => {
    await expect(
      runAttempt(
        {} as SendDeps,
        { purpose: 'retry_prompt', channel: 'private_reply' } as SendRequest,
        {} as PurposeHandlers,
      ),
    ).rejects.toThrow(RangeError);
  });
  it('sends a public reply and settles the attempt', async () => {
    await runAttempt(deps(), request(), handlers);
    const result = await rows();
    expect(fake.calls).toHaveLength(1);
    expect(result.job.status).toBe('done');
    expect(result.attempts[0]?.status).toBe('succeeded');
    expect(onSuccess).toHaveBeenCalledOnce();
  });
  it('records a failed guard and makes no platform call', async () => {
    clock.advance(25 * 3600000);
    // Re-activate a fresh lease after advancing the business clock.
    await db.sql
      .updateTable('jobs')
      .set({ lease_until: new Date(clock.now().getTime() + 60000) })
      .where('id', '=', job.id)
      .execute();
    await runAttempt(deps(), request(), handlers);
    const result = await rows();
    expect(fake.calls).toHaveLength(0);
    expect(result.attempts[0]?.error_class).toBe('expired');
    expect(result.job.status).toBe('done');
    expect(onTerminalFailure).toHaveBeenCalledOnce();
  });
  it.each([
    [resetAfterSend({ landed: true }), 'unknown'],
    [beforeWrite('refused'), 'failed'],
  ] as const)('records network failure as %s', async (outcome, expected) => {
    fake.script('replyToComment', outcome);
    await runAttempt(deps(), request(), handlers);
    const result = await rows();
    expect(result.attempts[0]?.status).toBe(expected);
    expect(result.job.status).toBe('queued');
  });
  it('rechecks an account pause after claim', async () => {
    await withTx(db.db, (tx) =>
      pauseAccountUntil(tx, {
        accountId: 'account',
        until: new Date(NOW.getTime() + 30000),
        reason: 'usage',
      }),
    );
    await runAttempt(deps(), request(), handlers);
    const result = await rows();
    expect(fake.calls).toHaveLength(0);
    expect(result.attempts).toHaveLength(0);
    expect(result.job.status).toBe('queued');
    expect(result.job.attempts).toBe(0);
  });
  it.each([
    [rateLimit(17), 'active'],
    [abuse613(), 'paused_abuse'],
    [reauth190(), 'reauth_required'],
  ] as const)('handles classified account effects', async (outcome, state) => {
    fake.script('replyToComment', outcome);
    await runAttempt(deps(), request(), handlers);
    expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendState).toBe(state);
  });
  it('pauses the account on successful usage warning', async () => {
    fake.script('replyToComment', usageAt90());
    await runAttempt(deps(), request(), handlers);
    expect(
      (await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendsPausedUntil,
    ).not.toBeNull();
  });
  it('drops a prompt whose wait is no longer open', async () => {
    await runAttempt(deps(), { ...request(), purpose: 'prompt', waitId: randomUUID() }, handlers);
    const result = await rows();
    expect(fake.calls).toHaveLength(0);
    expect(result.attempts).toHaveLength(0);
    expect(result.job.status).toBe('done');
    expect(onSuccess).not.toHaveBeenCalled();
  });
  it('records an aborted call as unknown', async () => {
    const controller = new AbortController();
    fake.blockForever('replyToComment');
    const pending = runAttempt(deps(), { ...request(), signal: controller.signal }, handlers);
    await vi.waitFor(() => expect(fake.calls).toHaveLength(1));
    controller.abort();
    await pending;
    expect((await rows()).attempts[0]?.status).toBe('unknown');
  });
  it('rolls back result mutations when a handler throws', async () => {
    const count = async () =>
      (await metrics.accountStateChangesTotal.get()).values.find(
        (entry) => entry.labels['to'] === 'reauth_required',
      )?.value ?? 0;
    const before = await count();
    handlers.onTerminalFailure = vi.fn<PurposeHandlers['onTerminalFailure']>(async () => {
      throw new Error('handler failed');
    });
    fake.script('replyToComment', reauth190());
    await expect(runAttempt(deps(), request(), handlers)).rejects.toThrow('handler failed');
    expect((await rows()).attempts[0]?.status).toBe('in_flight');
    expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendState).toBe('active');
    expect(await count()).toBe(before);
  });
  it('retries a restarted settlement without repeating the platform call or post-commit work', async () => {
    let calls = 0;
    const committed = vi.fn<() => void>();
    handlers.onSuccess = vi.fn<PurposeHandlers['onSuccess']>(async (_tx, _result, post) => {
      calls++;
      post.add(committed);
      if (calls === 1) throw new RestartTransaction('wait rekeyed');
    });
    await runAttempt(deps(), request(), handlers);
    expect(fake.calls).toHaveLength(1);
    expect(calls).toBe(2);
    expect(committed).toHaveBeenCalledOnce();
    expect((await rows()).attempts[0]?.status).toBe('succeeded');
    expect((await rows()).job.status).toBe('done');
  });
  it('bounds repeated settlement restarts without repeating the platform call', async () => {
    const committed = vi.fn<() => void>();
    const handler = vi.fn<PurposeHandlers['onSuccess']>(async (_tx, _result, post) => {
      post.add(committed);
      throw new RestartTransaction('wait keeps rekeying');
    });
    handlers.onSuccess = handler;
    await expect(runAttempt(deps(), request(), handlers)).rejects.toBeInstanceOf(
      RestartTransaction,
    );
    expect(handler).toHaveBeenCalledTimes(3);
    expect(fake.calls).toHaveLength(1);
    expect(committed).not.toHaveBeenCalled();
    expect((await rows()).attempts[0]?.status).toBe('in_flight');
  });
  it('does not send with an obsolete lease', async () => {
    await runAttempt(deps(), { ...request(), job: { ...job, leaseToken: randomUUID() } }, handlers);
    expect(fake.calls).toHaveLength(0);
    expect((await rows()).attempts).toHaveLength(0);
  });

  it('fails permanently when the account row is missing', async () => {
    const alert = vi.spyOn(log, 'error');
    const count = async () => (await metrics.sendNoAccountTotal.get()).values[0]?.value ?? 0;
    const before = await count();
    await db.sql.deleteFrom('accounts').where('account_id', '=', 'account').execute();
    try {
      await runAttempt(deps(), request(), handlers);
      const result = await rows();
      expect(result.job.status).toBe('done');
      expect(result.attempts).toHaveLength(0);
      expect(fake.calls).toHaveLength(0);
      expect(await count()).toBe(before + 1);
      expect(alert).toHaveBeenCalledWith({ accountId: 'account' }, 'send account missing');
      expect(onTerminalFailure).toHaveBeenCalledWith(
        expect.anything(),
        { errorClass: 'permanent' },
        expect.anything(),
      );
    } finally {
      alert.mockRestore();
    }
  });
  it.each([4, 341] as const)('pauses the app on code %s', async (code) => {
    fake.script('replyToComment', rateLimit(code));
    await runAttempt(deps(), request(), handlers);
    const app = await db.sql
      .selectFrom('accounts')
      .select('sends_paused_until')
      .where('account_id', '=', '*')
      .executeTakeFirstOrThrow();
    expect(app.sends_paused_until).not.toBeNull();
    expect((await rows()).job.attempts).toBe(0);
  });
  it('pauses and halves the account on 1996', async () => {
    fake.script('replyToComment', abuse1996());
    await runAttempt(deps(), request(), handlers);
    const account = await withTx(db.db, (tx) => getAccount(tx, 'account'));
    expect(account?.sendsPausedUntil).toEqual(new Date(NOW.getTime() + config.abuse1996PauseMs));
    expect(account?.rateFactor).toBe(0.5);
    expect(account?.prTokens).toBe(0);
    expect(account?.sendTokens).toBe(0);
  });
  it('uses the fresh run contact for an in-window DM', async () => {
    await withTx(db.db, async (tx) => {
      await setRunContact(tx, run.id, 'rebound');
      await upsertInboundContact(tx, {
        id: randomUUID(),
        key: { platform: 'instagram', accountId: 'account', igsid: 'rebound' },
        lastInboundAt: NOW,
      });
    });
    await runAttempt(deps(), { ...request(), channel: 'dm' }, handlers);
    expect(fake.calls[0]).toMatchObject({
      method: 'sendMessage',
      input: { recipientIgsid: 'rebound' },
    });
    expect((await rows()).attempts[0]?.recipient_igsid).toBe('rebound');
  });
  it('sends a private reply using the trigger comment', async () => {
    fake.comments.add({ id: 'comment', authorId: 'person', text: 'pricing' });
    await runAttempt(deps(), { ...request(), channel: 'private_reply' }, handlers);
    expect(fake.calls[0]).toMatchObject({
      method: 'sendPrivateReply',
      input: { commentId: 'comment', retryAfterAmbiguous: false },
    });
    expect((await rows()).attempts[0]?.recipient_igsid).toBe('person');
  });
  it('checks the window after a blocked lease lock is acquired', async () => {
    await db.sql
      .updateTable('runs')
      .set({ trigger_comment_at: new Date(NOW.getTime() - 86400000 + config.skewMs + 1000) })
      .where('id', '=', run.id)
      .execute();
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM jobs WHERE id = $1 FOR UPDATE', [job.id]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = runAttempt(deps(), request(), handlers);
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      clock.advance(2000);
      await blocker.query('COMMIT');
      await pending;
      expect(fake.calls).toHaveLength(0);
      expect((await rows()).attempts[0]?.error_class).toBe('expired');
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });

  it('discards a result after the lease is replaced during the platform call', async () => {
    const gateway = {
      ...fake.gateway,
      replyToComment: async (
        input: Parameters<typeof fake.gateway.replyToComment>[0],
        callSignal: AbortSignal,
      ) => {
        const result = await fake.gateway.replyToComment(input, callSignal);
        await db.sql
          .updateTable('jobs')
          .set({ lease_token: randomUUID() })
          .where('id', '=', job.id)
          .execute();
        return result;
      },
    };
    await runAttempt({ ...deps(), gateway }, request(), handlers);
    expect(fake.calls).toHaveLength(1);
    expect((await rows()).attempts[0]?.status).toBe('in_flight');
    expect(onSuccess).not.toHaveBeenCalled();
  });
  it('discards a result when the attempt has already left in_flight', async () => {
    const gateway = {
      ...fake.gateway,
      replyToComment: async (
        input: Parameters<typeof fake.gateway.replyToComment>[0],
        callSignal: AbortSignal,
      ) => {
        const result = await fake.gateway.replyToComment(input, callSignal);
        await db.sql
          .updateTable('step_executions')
          .set({ status: 'unknown', finished_at: NOW })
          .where('run_id', '=', run.id)
          .execute();
        return result;
      },
    };
    await runAttempt({ ...deps(), gateway }, request(), handlers);
    expect(fake.calls).toHaveLength(1);
    expect((await rows()).attempts[0]?.status).toBe('unknown');
    expect((await rows()).job.status).toBe('running');
    expect(onSuccess).not.toHaveBeenCalled();
  });
  it('escalates a second 1996 after the pause through the send path', async () => {
    fake.script('replyToComment', abuse1996(), abuse1996());
    await runAttempt(deps(), request(), handlers);
    clock.advance(config.abuse1996PauseMs + 2000);
    const [next] = await claim(db.db, {
      hooks: testDeadHooks,
      now: clock.now(),
      limit: 1,
      leaseMs: 60000,
      log,
    });
    if (next === undefined) throw new Error('rescheduled job missing');
    const activated = await withTx(db.db, (tx) => activate(tx, next, clock, signal));
    if (activated.status !== 'activated') throw new Error('activation failed');
    job = { ...next, attempts: activated.attempts };
    await runAttempt(deps(), request(), handlers);
    expect(fake.calls).toHaveLength(2);
    expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendState).toBe(
      'paused_abuse',
    );
  });

  it.each(
    ['step', 'prompt', 'retry_prompt'].flatMap((purpose) =>
      ['resume', '1996'].map((source) => ({
        purpose: purpose as 'step' | 'prompt' | 'retry_prompt',
        source,
      })),
    ),
  )('pacing applies half-rate for $purpose after $source', async ({ purpose, source }) => {
    const start = source === '1996' ? new Date(NOW.getTime() + config.abuse1996PauseMs) : NOW;
    const pacedConfig = {
      ...config,
      buckets: { prCapacity: 1, prRefillPerHour: 3600, sendCapacity: 1, sendRefillPerSecond: 2 },
    };
    await db.sql
      .updateTable('jobs')
      .set({ status: 'done', lease_token: null, lease_until: null, attempt_started: false })
      .where('id', '=', job.id)
      .execute();
    const wait = await withTx(db.db, async (tx) => {
      if (source === '1996')
        await apply1996(tx, {
          accountId: 'account',
          now: NOW,
          pauseMs: config.abuse1996PauseMs,
          halfRateMs: 86400000,
        });
      else await resume(tx, { accountId: 'account', now: NOW, halfRateMs: 86400000 });
      await upsertInboundContact(tx, {
        id: randomUUID(),
        key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
        lastInboundAt: NOW,
      });
      return openOrQueueWait(tx, {
        run,
        stepId: 'ask',
        promptKind: 'dm',
        now: NOW,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
    });
    if (wait.wait === null) throw new Error('wait missing');
    const waitId = wait.wait.id;
    clock.set(start);
    const kind =
      purpose === 'step'
        ? 'execute_step'
        : purpose === 'prompt'
          ? 'send_prompt'
          : 'send_retry_prompt';
    const body =
      purpose === 'step'
        ? { runId: run.id, cursorSeq: 0 }
        : purpose === 'prompt'
          ? { waitId }
          : { waitId, invalidCount: 1 };
    const send = async (newJob: boolean) => {
      if (newJob)
        await withTx(db.db, (tx) =>
          enqueue(tx, {
            kind,
            body,
            dedupeKey: `pacing:${randomUUID()}`,
            accountId: 'account',
            envelope: { accountId: 'account', runId: run.id, waitId },
            runAt: clock.now(),
            now: clock.now(),
          }),
        );
      const [next] = await claim(db.db, {
        hooks: testDeadHooks,
        now: clock.now(),
        limit: 1,
        leaseMs: 60000,
        log,
      });
      if (next === undefined) throw new Error('pacing job missing');
      const active = await withTx(db.db, (tx) => activate(tx, next, clock, signal));
      if (active.status !== 'activated') throw new Error('activation failed');
      job = { ...next, attempts: active.attempts };
      await runAttempt(
        { ...deps(), config: pacedConfig },
        {
          ...request(),
          purpose,
          channel: purpose === 'step' ? 'private_reply' : 'dm',
          waitId,
        },
        handlers,
      );
    };
    clock.advance(500);
    await send(true);
    expect(fake.calls).toHaveLength(0);
    clock.advance(purpose === 'step' ? 1500 : 500);
    await send(false);
    expect(fake.calls).toHaveLength(1);
    clock.set(new Date(start.getTime() + 86400000 - 1000));
    await db.sql
      .updateTable('accounts')
      .set({
        pr_tokens: 0,
        send_tokens: 0,
        pr_refilled_at: clock.now(),
        send_refilled_at: clock.now(),
      })
      .where('account_id', '=', 'account')
      .execute();
    await db.sql
      .updateTable('runs')
      .set({ trigger_comment_at: clock.now() })
      .where('id', '=', run.id)
      .execute();
    await withTx(db.db, (tx) =>
      upsertInboundContact(tx, {
        id: randomUUID(),
        key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
        lastInboundAt: clock.now(),
      }),
    );
    clock.advance(500);
    await send(true);
    expect(fake.calls).toHaveLength(1);
    clock.advance(1000);
    await send(false);
    expect(fake.calls).toHaveLength(2);
    await db.sql
      .updateTable('accounts')
      .set({
        pr_tokens: 0,
        send_tokens: 0,
        pr_refilled_at: clock.now(),
        send_refilled_at: clock.now(),
      })
      .where('account_id', '=', 'account')
      .execute();
    clock.advance(purpose === 'step' ? 1000 : 500);
    await send(true);
    expect(fake.calls).toHaveLength(3);
  });

  it.each([abuse613(), unknown613(), policyBlock368()])(
    'pauses and alerts on abuse-class responses',
    async (outcome) => {
      const alert = vi.spyOn(log, 'error');
      try {
        fake.script('replyToComment', outcome);
        await runAttempt(deps(), request(), handlers);
        expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendState).toBe(
          'paused_abuse',
        );
        expect(alert).toHaveBeenCalled();
      } finally {
        alert.mockRestore();
      }
    },
  );
  it.each([rateLimit(17), rateLimit(32), rateLimit613()])(
    'pauses one account for rate-limit responses without consuming a job attempt',
    async (outcome) => {
      fake.script('replyToComment', outcome);
      await runAttempt(deps(), request(), handlers);
      expect(
        (await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendsPausedUntil,
      ).not.toBeNull();
      expect((await rows()).job.attempts).toBe(0);
      const app = await db.sql
        .selectFrom('accounts')
        .select('sends_paused_until')
        .where('account_id', '=', '*')
        .executeTakeFirstOrThrow();
      expect(app.sends_paused_until).toBeNull();
    },
  );
  it('prevents another account claimed before an app pause from sending', async () => {
    const accountB = 'account-b';
    const runBId = randomUUID();
    const runB = await withTx(db.db, async (tx) => {
      await upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: accountB,
        now: NOW,
        buckets: config.buckets,
      });
      const inserted = await insertRun(tx, {
        id: runBId,
        automationId: run.automationId,
        automationVersionId: run.automationVersionId,
        platform: 'instagram',
        accountId: accountB,
        triggerCommentId: 'comment-b',
        triggerParentCommentId: null,
        postId: 'post-b',
        contactIgsid: 'person-b',
        triggerAuthorId: 'person-b',
        triggerCommentAt: NOW,
        triggerKey: 'trigger-b',
        onceKey: null,
        now: NOW,
      });
      if (inserted === null) throw new Error('run B missing');
      await enqueue(tx, {
        kind: 'execute_step',
        body: { runId: runBId, cursorSeq: 0 },
        dedupeKey: `step:${runBId}:0`,
        accountId: accountB,
        envelope: { accountId: accountB, runId: runBId },
        now: NOW,
        runAt: NOW,
      });
      return inserted;
    });
    const [jobB] = await claim(db.db, {
      hooks: testDeadHooks,
      now: NOW,
      limit: 1,
      leaseMs: 60000,
      log,
    });
    if (jobB === undefined) throw new Error('job B missing');
    const activated = await withTx(db.db, (tx) => activate(tx, jobB, clock, signal));
    if (activated.status !== 'activated') throw new Error('job B activation failed');
    fake.script('replyToComment', rateLimit(4));
    await runAttempt(deps(), request(), handlers);
    await runAttempt(
      deps(),
      { ...request(), run: runB, job: { ...jobB, attempts: activated.attempts } },
      handlers,
    );
    expect(fake.calls).toHaveLength(1);
    const row = await db.sql
      .selectFrom('jobs')
      .selectAll()
      .where('id', '=', jobB.id)
      .executeTakeFirstOrThrow();
    expect(row.status).toBe('queued');
    expect(row.attempts).toBe(0);
  });
  it('does not send or spend a token if the window closes while waiting for the account row', async () => {
    await db.sql
      .updateTable('runs')
      .set({ trigger_comment_at: new Date(NOW.getTime() - 86400000 + config.skewMs + 1000) })
      .where('id', '=', run.id)
      .execute();
    const before = await withTx(db.db, (tx) => getAccount(tx, 'account'));
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query("SELECT id FROM accounts WHERE account_id = 'account' FOR UPDATE");
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = runAttempt(deps(), request(), handlers);
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      clock.advance(2000);
      await blocker.query('COMMIT');
      await pending;
      expect(fake.calls).toHaveLength(0);
      expect((await rows()).attempts[0]?.error_class).toBe('expired');
      expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendTokens).toBe(
        before?.sendTokens,
      );
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });
  it.each([
    { delay: 2000, expiredLease: false },
    { delay: 61000, expiredLease: true },
  ])(
    'checks window and lease after waiting $delay ms on the run lock',
    async ({ delay, expiredLease }) => {
      await db.sql
        .updateTable('runs')
        .set({ trigger_comment_at: new Date(NOW.getTime() - 86400000 + config.skewMs + 1000) })
        .where('id', '=', run.id)
        .execute();
      const before = await withTx(db.db, (tx) => getAccount(tx, 'account'));
      const blocker = await db.pool.connect();
      try {
        await blocker.query('BEGIN');
        await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [run.id]);
        const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
          ?.pid;
        if (pid === undefined) throw new Error('missing blocker pid');
        const pending = runAttempt(deps(), request(), handlers);
        await vi.waitFor(async () => {
          const waiters = await db.pool.query<{ blocked: boolean }>(
            'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
            [pid],
          );
          expect(waiters.rows[0]?.blocked).toBe(true);
        });
        clock.advance(delay);
        await blocker.query('COMMIT');
        await pending;
        expect(fake.calls).toHaveLength(0);
        const state = await rows();
        expect(state.attempts.map((attempt) => attempt.error_class)).toEqual(
          expiredLease ? [] : ['expired'],
        );
        expect(state.job.status).toBe(expiredLease ? 'running' : 'done');
        expect(onTerminalFailure).toHaveBeenCalledTimes(expiredLease ? 0 : 1);
        expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendTokens).toBe(
          before?.sendTokens,
        );
      } finally {
        await blocker.query('ROLLBACK');
        blocker.release();
      }
    },
  );
  it('rechecks a renewed DM window after waiting for the run lock', async () => {
    const key = { platform: 'instagram' as const, accountId: 'account', igsid: 'person' };
    await withTx(db.db, (tx) =>
      upsertInboundContact(tx, {
        id: randomUUID(),
        key,
        lastInboundAt: new Date(NOW.getTime() - 86400000),
      }),
    );
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('SELECT id FROM runs WHERE id = $1 FOR UPDATE', [run.id]);
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = runAttempt(deps(), { ...request(), channel: 'dm' }, handlers);
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      await withTx(db.db, (tx) =>
        upsertInboundContact(tx, { id: randomUUID(), key, lastInboundAt: NOW }),
      );
      await blocker.query('COMMIT');
      await pending;
      expect(fake.calls).toMatchObject([
        { method: 'sendMessage', input: { recipientIgsid: 'person' } },
      ]);
      expect(onTerminalFailure).not.toHaveBeenCalled();
      expect(onSuccess).toHaveBeenCalledOnce();
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });
  it('refunds the last job attempt when repeated preparation restarts occur before a send', async () => {
    const opened = await withTx(db.db, async (tx) => {
      await upsertInboundContact(tx, {
        id: randomUUID(),
        key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
        lastInboundAt: NOW,
      });
      return openOrQueueWait(tx, {
        run,
        stepId: 'ask',
        promptKind: 'dm',
        now: NOW,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
    });
    if (opened.wait === null) throw new Error('wait missing');
    const existing = await rows();
    await db.sql
      .updateTable('jobs')
      .set({ attempts: existing.job.max_attempts })
      .where('id', '=', job.id)
      .execute();
    const keyLock = vi
      .spyOn(userLock, 'lockWaitKey')
      .mockRejectedValue(new RestartTransaction('rekey'));
    try {
      await runAttempt(
        deps(),
        { ...request(), purpose: 'prompt', channel: 'dm', waitId: opened.wait.id },
        handlers,
      );
      expect(keyLock).toHaveBeenCalledTimes(2);
      expect(fake.calls).toHaveLength(0);
      const result = await rows();
      expect(result.attempts).toHaveLength(0);
      expect(result.job).toMatchObject({
        status: 'queued',
        attempts: existing.job.max_attempts - 1,
        run_at: new Date(NOW.getTime() + 5000),
      });
      expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendTokens).toBe(10);
    } finally {
      keyLock.mockRestore();
    }
  });
  it('drops a prompt closed while the account token is blocked without spending a token', async () => {
    const opened = await withTx(db.db, async (tx) => {
      await upsertInboundContact(tx, {
        id: randomUUID(),
        key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
        lastInboundAt: NOW,
      });
      return openOrQueueWait(tx, {
        run,
        stepId: 'ask',
        promptKind: 'dm',
        now: NOW,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
    });
    if (opened.wait === null) throw new Error('wait missing');
    const waitId = opened.wait.id;
    const before = await withTx(db.db, (tx) => getAccount(tx, 'account'));
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query("SELECT id FROM accounts WHERE account_id = 'account' FOR UPDATE");
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = runAttempt(
        deps(),
        { ...request(), purpose: 'prompt', channel: 'dm', waitId },
        handlers,
      );
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      await withTx(db.db, (tx) =>
        closeWait(tx, {
          waitId,
          to: 'cancelled',
          endReason: 'cancelled',
          runEffect: { kind: 'end' },
          now: NOW,
          clock,
          promotion: config.promotion,
          post: new PostCommit(),
          log,
        }),
      );
      await blocker.query('COMMIT');
      await pending;
      expect(fake.calls).toHaveLength(0);
      expect((await rows()).attempts).toHaveLength(0);
      expect((await rows()).job.status).toBe('done');
      expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendTokens).toBe(
        before?.sendTokens,
      );
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });

  it.each([true, false])(
    'rechecks rebound recipient and inbound window (inbound %s)',
    async (hasInbound) => {
      const opened = await withTx(db.db, async (tx) => {
        await upsertInboundContact(tx, {
          id: randomUUID(),
          key: { platform: 'instagram', accountId: 'account', igsid: 'person' },
          lastInboundAt: NOW,
        });
        return openOrQueueWait(tx, {
          run,
          stepId: 'ask',
          promptKind: 'dm',
          now: NOW,
          queueCap: 3,
          post: new PostCommit(),
          log,
        });
      });
      if (opened.wait === null) throw new Error('wait missing');
      const wait = opened.wait;
      const blocker = await db.pool.connect();
      try {
        await blocker.query('BEGIN');
        await blocker.query("SELECT id FROM accounts WHERE account_id = 'account' FOR UPDATE");
        const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
          ?.pid;
        if (pid === undefined) throw new Error('missing blocker pid');
        const pending = runAttempt(
          deps(),
          { ...request(), purpose: 'prompt', channel: 'dm', waitId: wait.id },
          handlers,
        );
        await vi.waitFor(async () => {
          const waiters = await db.pool.query<{ blocked: boolean }>(
            'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
            [pid],
          );
          expect(waiters.rows[0]?.blocked).toBe(true);
        });
        await withTx(db.db, async (tx) => {
          await rebindOnPromptSuccess(tx, {
            wait,
            run,
            recipientId: 'rebound',
            now: NOW,
            post: new PostCommit(),
            log,
          });
          if (hasInbound)
            await upsertInboundContact(tx, {
              id: randomUUID(),
              key: { platform: 'instagram', accountId: 'account', igsid: 'rebound' },
              lastInboundAt: NOW,
            });
        });
        await blocker.query('COMMIT');
        await pending;
        expect(fake.calls).toMatchObject(
          hasInbound ? [{ method: 'sendMessage', input: { recipientIgsid: 'rebound' } }] : [],
        );
        expect((await rows()).attempts[0]?.error_class).toBe(hasInbound ? null : 'window_closed');
        expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendTokens).toBe(
          hasInbound ? 9 : 10,
        );
      } finally {
        await blocker.query('ROLLBACK');
        blocker.release();
      }
    },
  );

  it('rechecks a failed guard when the contact is rebound during its read', async () => {
    const opened = await withTx(db.db, async (tx) => {
      await upsertInboundContact(tx, {
        id: randomUUID(),
        key: { platform: 'instagram', accountId: 'account', igsid: 'rebound' },
        lastInboundAt: NOW,
      });
      return openOrQueueWait(tx, {
        run,
        stepId: 'ask',
        promptKind: 'dm',
        now: NOW,
        queueCap: 3,
        post: new PostCommit(),
        log,
      });
    });
    if (opened.wait === null) throw new Error('wait missing');
    const wait = opened.wait;
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query('LOCK TABLE contacts IN ACCESS EXCLUSIVE MODE');
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = runAttempt(
        deps(),
        { ...request(), purpose: 'prompt', channel: 'dm', waitId: wait.id },
        handlers,
      );
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      await withTx(db.db, (tx) =>
        rebindOnPromptSuccess(tx, {
          wait,
          run,
          recipientId: 'rebound',
          now: NOW,
          post: new PostCommit(),
          log,
        }),
      );
      await blocker.query('COMMIT');
      await pending;
      expect(fake.calls).toMatchObject([
        { method: 'sendMessage', input: { recipientIgsid: 'rebound' } },
      ]);
      expect(onTerminalFailure).not.toHaveBeenCalled();
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });

  it('reschedules when an app-wide pause commits while the account row is locked', async () => {
    const blocker = await db.pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query("SELECT id FROM accounts WHERE account_id = 'account' FOR UPDATE");
      const pid = (await blocker.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing blocker pid');
      const pending = runAttempt(deps(), request(), handlers);
      await vi.waitFor(async () => {
        const waiters = await db.pool.query<{ blocked: boolean }>(
          'SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS blocked',
          [pid],
        );
        expect(waiters.rows[0]?.blocked).toBe(true);
      });
      await withTx(db.db, (tx) => pauseAppUntil(tx, { until: new Date(NOW.getTime() + 60000) }));
      await blocker.query('COMMIT');
      await pending;
      expect(fake.calls).toHaveLength(0);
      expect((await rows()).job).toMatchObject({
        status: 'queued',
        run_at: new Date(NOW.getTime() + 60000),
      });
      expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendTokens).toBe(10);
    } finally {
      await blocker.query('ROLLBACK');
      blocker.release();
    }
  });
});
