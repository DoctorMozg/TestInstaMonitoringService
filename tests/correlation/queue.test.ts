import { randomUUID } from 'node:crypto';
import { withTx } from '#db/connection';
import { enqueue } from '#jobs/enqueue';
import { cancelKey, retryKey } from '#jobs/kinds';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { alreadyReplied, timeoutAfterSend } from '#platform/fake/scenarios';
import { createCorrelationHarness } from './harness.ts';
import { startTestDatabase, type TestDatabase } from '../support/postgres.ts';

let database: TestDatabase;
beforeAll(async () => {
  database = await startTestDatabase();
});
afterAll(async () => {
  await database?.stop();
});
beforeEach(async () => {
  await database.reset();
});

describe('wait correlation', () => {
  it('two automations, one user: second `queued`, promoted when the first closes, `send_prompt` enqueued 30 s later and sent only then', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.seed('post-scoped.json');
    await h.comment('first');
    await h.driver.drain();
    await h.comment('second', 'person', '17900000000000001');
    await h.driver.drain();
    const waits = await database.sql.selectFrom('waits').selectAll().orderBy('queued_at').execute();
    expect(waits.map((w) => w.status).sort()).toEqual(['open', 'queued']);
    const queued = waits.find((w) => w.status === 'queued');
    expect(queued).toBeDefined();
    expect(h.fake.calls.filter((c) => c.method === 'sendPrivateReply')).toHaveLength(1);
    await h.dm('answer', 'person', 'first@example.com');
    await h.driver.drain();
    const promoted = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    const prompt = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', `prompt:${promoted.id}`)
      .executeTakeFirstOrThrow();
    expect(promoted.id).toBe(queued?.id);
    expect(prompt.kind).toBe('send_prompt');
    expect(prompt.run_at.getTime()).toBe(h.clock.now().getTime() + 30_000);
    expect(h.fake.calls.filter((c) => c.method === 'sendPrivateReply')).toHaveLength(1);
    h.clock.advance(29_999);
    await h.driver.drain();
    expect(h.fake.calls.filter((c) => c.method === 'sendPrivateReply')).toHaveLength(1);
    h.clock.advance(1);
    await h.driver.drain();
    expect(h.fake.calls.filter((c) => c.method === 'sendPrivateReply')).toHaveLength(2);
  });

  it('two consecutive `collect_input` steps: the second prompts at once (no quiet period), and a correction sent after it is accepted into the second wait as the stated premise', async () => {
    const h = createCorrelationHarness(database);
    await h.seed('two-collects.json');
    await h.comment('comment', 'person', 'post', 'newsletter');
    await h.driver.drain();
    await h.dm('first', 'person', 'personal@example.com');
    await h.driver.drain();
    const second = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    expect(second.step_id).toBe('ask_work_email');
    expect(second.prompt_sent_at?.getTime()).toBe(h.clock.now().getTime());
    await h.dm('correction', 'person', 'corrected@example.com');
    await h.driver.drain();
    const run = await database.sql.selectFrom('runs').selectAll().executeTakeFirstOrThrow();
    expect(run.context).toEqual({
      email: 'personal@example.com',
      work_email: 'corrected@example.com',
    });
    expect(run.status).toBe('ended');
  });

  it("DM sent before the promoted wait's prompt attempt started is not credited to it; a DM sent after it started is (the stated premise)", async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.seed('post-scoped.json');
    await h.comment('first');
    await h.driver.drain();
    await h.comment('second', 'person', '17900000000000001');
    await h.driver.drain();
    const queued = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'queued')
      .executeTakeFirstOrThrow();
    await h.dm('first-answer', 'person', 'first@example.com');
    await h.driver.drain();
    h.clock.advance(6_000);
    await h.dm('early', 'person', 'early@example.com');
    const early = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .where('external_id', '=', 'early')
      .executeTakeFirstOrThrow();
    expect(early.routing_outcome).toBeNull();
    h.clock.advance(24_000);
    await h.driver.runKind('send_prompt');
    const attempt = await database.sql
      .selectFrom('step_executions')
      .selectAll()
      .where('run_id', '=', queued.run_id)
      .where('channel', '=', 'private_reply')
      .executeTakeFirstOrThrow();
    expect(attempt.started_at.getTime() - early.event_at.getTime()).toBeGreaterThan(5_000);
    await h.driver.runKind('process_inbox');
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('id', '=', early.id)
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('unmatched');
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', queued.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('open');
    h.clock.advance(1);
    await h.dm('after', 'person', 'second@example.com');
    const after = await database.sql
      .selectFrom('inbox_events')
      .select('event_at')
      .where('external_id', '=', 'after')
      .executeTakeFirstOrThrow();
    expect(after.event_at.getTime()).toBeGreaterThan(attempt.started_at.getTime());
    await h.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', queued.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('satisfied');
    expect(
      (
        await database.sql
          .selectFrom('runs')
          .select('context')
          .where('id', '=', queued.run_id)
          .executeTakeFirstOrThrow()
      ).context,
    ).toEqual({ email: 'second@example.com' });
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'after')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('answered');
    expect(
      await database.sql
        .selectFrom('waits')
        .select('status')
        .where('status', '=', 'satisfied')
        .execute(),
    ).toHaveLength(2);
  });

  it('reply and timeout racing leave exactly one terminal state', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.comment('comment');
    await h.driver.drain();
    h.clock.advance(24 * 60 * 60 * 1000);
    await h.dm('race', 'person', 'race@example.com');
    const holder = await database.pool.connect();
    let racing: Promise<unknown> | undefined;
    try {
      await holder.query('BEGIN');
      const pid = (await holder.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing lock holder pid');
      await holder.query(
        "SELECT pg_advisory_xact_lock(hashtextextended('instagram:account:person', 0))",
      );
      racing = Promise.all([h.driver.drain({ maxJobs: 1 }), h.driver.drain({ maxJobs: 1 })]);
      let blocked = 0;
      for (let i = 0; i < 200; i++) {
        const result = await database.pool.query<{ count: string }>(
          'SELECT count(*) AS count FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))',
          [pid],
        );
        blocked = Number(result.rows[0]?.count ?? 0);
        if (blocked >= 2) break;
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
      expect(blocked).toBeGreaterThanOrEqual(2);
      expect(
        (await database.sql.selectFrom('waits').select('status').executeTakeFirstOrThrow()).status,
      ).toBe('open');
      expect(
        (
          await database.sql
            .selectFrom('inbox_events')
            .select('routing_outcome')
            .where('external_id', '=', 'race')
            .executeTakeFirstOrThrow()
        ).routing_outcome,
      ).toBeNull();
      await holder.query('COMMIT');
      await racing;
    } finally {
      await holder.query('ROLLBACK');
      holder.release();
      if (racing !== undefined) await racing;
    }
    await h.driver.drain();
    const waits = await database.sql.selectFrom('waits').selectAll().execute();
    expect(waits).toHaveLength(1);
    expect(['satisfied', 'timed_out']).toContain(waits[0]?.status);
    const run = await database.sql.selectFrom('runs').selectAll().executeTakeFirstOrThrow();
    const answered = waits[0]?.status === 'satisfied';
    expect(run.status).toBe('ended');
    expect(run.end_reason).toBe(answered ? 'completed' : 'timed_out');
    expect(run.context).toEqual(answered ? { email: 'race@example.com' } : {});
    const inbox = await database.sql
      .selectFrom('inbox_events')
      .select('routing_outcome')
      .where('external_id', '=', 'race')
      .executeTakeFirstOrThrow();
    expect(inbox.routing_outcome).toBe(answered ? 'answered' : 'unmatched');
    expect(h.fake.calls.filter((call) => call.method === 'sendMessage')).toHaveLength(
      answered ? 1 : 0,
    );
    expect(
      await database.sql
        .selectFrom('step_executions')
        .selectAll()
        .where('run_id', '=', run.id)
        .where('channel', '=', 'dm')
        .execute(),
    ).toHaveLength(answered ? 1 : 0);
  });

  it('reply before the prompt send is recorded: matched to the open wait', async () => {
    let started: () => void = () => {};
    let release: () => void = () => {};
    const startedPromise = new Promise<void>((resolve) => {
      started = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const h = createCorrelationHarness(database, (gateway) => ({
      ...gateway,
      sendPrivateReply: async (input, signal) => {
        const result = await gateway.sendPrivateReply(input, signal);
        started();
        await gate;
        return result;
      },
    }));
    await h.seed();
    await h.comment('comment');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    const sending = h.driver.runKind('send_prompt');
    try {
      await startedPromise;
      expect(
        (await database.sql.selectFrom('waits').select('prompt_sent_at').executeTakeFirstOrThrow())
          .prompt_sent_at,
      ).toBeNull();
      await h.dm('early', 'person', 'early@example.com');
      await h.driver.runKind('process_inbox');
      expect(
        (await database.sql.selectFrom('waits').select('status').executeTakeFirstOrThrow()).status,
      ).toBe('satisfied');
    } finally {
      release();
    }
    await sending;
    await h.driver.drain();
    expect(
      (await database.sql.selectFrom('runs').select('context').executeTakeFirstOrThrow()).context,
    ).toEqual({ email: 'early@example.com' });
  });

  it('`already_done` on a prompt starts the timeout and the wait times out; a `dm`-kind wait times out from its send; a retry prompt neither restarts the timeout nor moves the cursor', async () => {
    const initial = createCorrelationHarness(database);
    await initial.seed();
    initial.fake.script(
      'sendPrivateReply',
      timeoutAfterSend({ landed: true, echo: 'withhold' }),
      alreadyReplied(),
    );
    await initial.comment('first');
    await initial.driver.drain();
    const ambiguous = await database.sql
      .selectFrom('step_executions')
      .selectAll()
      .where('channel', '=', 'private_reply')
      .executeTakeFirstOrThrow();
    expect(ambiguous.status).toBe('unknown');
    initial.clock.advance(60_000);
    await initial.driver.drain();
    const firstWait = await database.sql.selectFrom('waits').selectAll().executeTakeFirstOrThrow();
    expect(firstWait.prompt_sent_at?.getTime()).toBe(ambiguous.started_at.getTime());
    const expectedTimeout = ambiguous.started_at.getTime() + 24 * 60 * 60 * 1000;
    expect(firstWait.timeout_at?.getTime()).toBe(expectedTimeout);
    const timeoutJob = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', `timeout:${firstWait.id}`)
      .executeTakeFirstOrThrow();
    expect(timeoutJob.kind).toBe('wait_timeout');
    expect(timeoutJob.status).toBe('queued');
    expect(timeoutJob.run_at.getTime()).toBe(expectedTimeout);
    initial.clock.set(new Date(expectedTimeout));
    await initial.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', firstWait.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('timed_out');
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('end_reason')
          .where('id', '=', firstWait.id)
          .executeTakeFirstOrThrow()
      ).end_reason,
    ).toBe('timed_out');
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', firstWait.run_id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'ended', end_reason: 'timed_out' });
    await database.reset();
    const h = createCorrelationHarness(database);
    await h.seed('two-collects.json');
    h.fake.script(
      'sendPrivateReply',
      timeoutAfterSend({ landed: true, echo: 'withhold' }),
      alreadyReplied(),
    );
    await h.comment('comment', 'person', 'post', 'newsletter');
    await h.driver.drain();
    h.clock.advance(60_000);
    await h.driver.drain();
    const first = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    expect(first.prompt_sent_at).not.toBeNull();
    expect(first.timeout_at).not.toBeNull();
    await h.dm('invalid', 'person', 'bad');
    await h.driver.runKind('process_inbox');
    const retry = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', retryKey(first.id, 1))
      .executeTakeFirstOrThrow();
    expect(retry.kind).toBe('send_retry_prompt');
    expect(retry.status).toBe('queued');
    await h.driver.runKind('send_retry_prompt');
    expect(
      (
        await database.sql
          .selectFrom('jobs')
          .select('status')
          .where('id', '=', retry.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('done');
    expect(
      h.fake.calls.filter((call) => call.method === 'sendMessage').map((call) => call.input.text),
    ).toEqual(["That doesn't look like an email, try again?"]);
    const afterRetry = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('id', '=', first.id)
      .executeTakeFirstOrThrow();
    expect(afterRetry.timeout_at?.getTime()).toBe(first.timeout_at?.getTime());
    expect(
      await database.sql
        .selectFrom('jobs')
        .selectAll()
        .where('kind', '=', 'wait_timeout')
        .where('dedupe_key', '=', `timeout:${first.id}`)
        .execute(),
    ).toHaveLength(1);
    expect(
      (await database.sql.selectFrom('runs').select('cursor').executeTakeFirstOrThrow()).cursor,
    ).toBe(0);
    await h.dm('valid', 'person', 'personal@example.com');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    const opened = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    expect(opened.prompt_kind).toBe('dm');
    expect(opened.prompt_sent_at).toBeNull();
    h.clock.advance(5 * 60_000);
    await h.driver.runKind('send_prompt');
    const second = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('id', '=', opened.id)
      .executeTakeFirstOrThrow();
    expect(second.prompt_sent_at?.getTime()).toBe(h.clock.now().getTime());
    expect(second.timeout_at?.getTime()).toBe(h.clock.now().getTime() + 24 * 60 * 60 * 1000);
    expect(second.opened_at?.getTime()).toBe(opened.opened_at?.getTime());
    h.clock.set(second.timeout_at!);
    await h.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', second.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('timed_out');
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('end_reason')
          .where('id', '=', second.id)
          .executeTakeFirstOrThrow()
      ).end_reason,
    ).toBe('timed_out');
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', second.run_id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'ended', end_reason: 'timed_out' });
  });

  it("cancelling A's open wait promotes B's queued wait, skipping cancelled runs", async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.seed('post-scoped.json');
    await h.comment('first', 'person', 'first-post');
    await h.driver.drain();
    h.clock.advance(1);
    await h.comment('second', 'person', 'second-post');
    await h.driver.drain();
    h.clock.advance(1);
    await h.comment('third', 'person', '17900000000000001');
    await h.driver.drain();
    const open = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    const run = await database.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', open.run_id)
      .executeTakeFirstOrThrow();
    const queued = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'queued')
      .execute();
    const queuedRuns = await database.sql
      .selectFrom('runs')
      .selectAll()
      .where(
        'id',
        'in',
        queued.map((w) => w.run_id),
      )
      .execute();
    const cancelledQueued = queued.find((w) =>
      queuedRuns.some(
        (r) => r.id === w.run_id && r.automation_version_id === run.automation_version_id,
      ),
    );
    const liveQueued = queued.find((w) =>
      queuedRuns.some(
        (r) => r.id === w.run_id && r.automation_version_id !== run.automation_version_id,
      ),
    );
    expect(cancelledQueued).toBeDefined();
    expect(liveQueued).toBeDefined();
    const cancelledRun = queuedRuns.find((candidate) => candidate.id === cancelledQueued!.run_id);
    expect(cancelledRun).toBeDefined();
    expect(run.created_at.getTime()).toBeLessThan(cancelledRun!.created_at.getTime());
    expect(cancelledQueued!.queued_at!.getTime()).toBeLessThan(liveQueued!.queued_at!.getTime());
    const requestId = randomUUID();
    await withTx(database.db, (tx) =>
      enqueue(tx, {
        kind: 'cancel_runs',
        body: {
          automationVersionId: run.automation_version_id,
          requestId,
          requestedAt: h.clock.now().toISOString(),
        },
        dedupeKey: cancelKey(run.automation_version_id, requestId),
        accountId: 'account',
        envelope: { accountId: 'account' },
        now: h.clock.now(),
        runAt: h.clock.now(),
      }),
    );
    await h.driver.drain();
    const allRuns = await database.sql.selectFrom('runs').selectAll().execute();
    expect(
      allRuns.filter(
        (r) => r.automation_version_id === run.automation_version_id && r.status === 'cancelled',
      ),
    ).toHaveLength(2);
    const next = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    const nextRun = await database.sql
      .selectFrom('runs')
      .selectAll()
      .where('id', '=', next.run_id)
      .executeTakeFirstOrThrow();
    expect(
      await database.sql
        .selectFrom('waits')
        .select(['status', 'end_reason'])
        .where('id', '=', open.id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'cancelled', end_reason: 'cancelled' });
    expect(next.id).toBe(liveQueued?.id);
    expect(
      await database.sql
        .selectFrom('waits')
        .select(['status', 'end_reason'])
        .where('id', '=', cancelledQueued!.id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'cancelled', end_reason: 'cancelled' });
    expect(nextRun.automation_version_id).not.toBe(run.automation_version_id);
    expect(nextRun.status).toBe('active');
  });

  it('promoted wait times out from its own send; a promoted `dm` wait after more than 24 h becomes `expired` and a non-first-prompt expiry does not time out at once', async () => {
    const h = createCorrelationHarness(database);
    await h.seed('two-collects.json');
    await h.seed('post-scoped.json');
    await h.comment('first', 'person', 'post', 'newsletter');
    await h.driver.drain();
    await h.comment('second', 'person', '17900000000000001');
    await h.driver.drain();
    await h.dm('answer', 'person', 'first@example.com');
    await h.driver.drain();
    const pendingDm = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('prompt_kind', '=', 'dm')
      .executeTakeFirstOrThrow();
    expect(pendingDm.status).toBe('queued');
    const promoted = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    expect(promoted.prompt_sent_at).toBeNull();
    h.clock.advance(30_000);
    await h.driver.drain();
    const sent = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('id', '=', promoted.id)
      .executeTakeFirstOrThrow();
    expect(sent.prompt_sent_at?.getTime()).toBe(h.clock.now().getTime());
    expect(sent.timeout_at?.getTime()).toBe(h.clock.now().getTime() + 48 * 60 * 60 * 1000);
    h.clock.set(sent.timeout_at!);
    await h.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', promoted.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('timed_out');
    const expired = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('id', '=', pendingDm.id)
      .executeTakeFirstOrThrow();
    expect(expired.status).toBe('expired');
    expect(expired.end_reason).toBe('window_guard');
    expect(expired.timeout_at).toBeNull();
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', expired.run_id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'ended', end_reason: 'window_guard' });
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', promoted.run_id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'ended', end_reason: 'timed_out' });
  });
});
