import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from '#db/automations';
import { sqlOf, withTx } from '#db/connection';
import { getLastInboundAt } from '#db/contacts';
import { getInboxEvent } from '#db/inbox-events';
import * as inboxEvents from '#db/inbox-events';
import { redactUnmatched } from '#db/retention';
import { advanceRun, getRun, insertRun } from '#db/runs';
import { finishAttempt, insertInFlight } from '#db/step-executions';
import { getWait } from '#db/waits';
import { decodeWebhook } from '#ingest/decode';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import { enqueue } from '#jobs/enqueue';
import { ingest } from '#jobs/ingest';
import { KIND_SPECS, rerouteKey } from '#jobs/kinds';
import * as jobResults from '#jobs/results';
import { createRunner } from '#jobs/runner';
import type { JobContext } from '#jobs/runner';
import { PostCommit } from '#shared/post-commit';
import { metrics } from '#shared/metrics';
import { closeWait } from '#waits/closer';
import { openOrQueueWait } from '#waits/open-wait';
import { lockSenderKey } from '#waits/user-lock';
import { createProcessInboxHandler, createRerouteUnmatchedHandler } from './router.ts';
import { rerouteUnmatched } from './reroute-unmatched.ts';

const NOW = new Date('2026-01-01T00:00:00Z');
const ACCOUNT = 'account';
const SENDER = 'sender';
const log = pino({ enabled: false });
let db: TestDatabase;
let clock: FakeClock;
let runId: string;
let waitId: string;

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

function deps() {
  return {
    hooks: testDeadHooks,
    db: db.db,
    clock,
    log,
    config: { skewMs: 5000, queueCap: 3, promotion: { skewMs: 5000, quietMs: 30000 } },
  };
}
async function seedWait(): Promise<void> {
  runId = randomUUID();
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
      accountId: ACCOUNT,
      name: 'test',
      definition,
      now: NOW,
    });
    const run = await insertRun(tx, {
      id: runId,
      automationId,
      automationVersionId: versionId,
      platform: 'instagram',
      accountId: ACCOUNT,
      triggerCommentId: 'comment',
      triggerParentCommentId: null,
      postId: 'post',
      contactIgsid: SENDER,
      triggerAuthorId: SENDER,
      triggerCommentAt: NOW,
      triggerKey: 'trigger',
      onceKey: null,
      now: NOW,
    });
    if (!run) throw new Error('expected run');
    const advanced = await advanceRun(tx, {
      id: run.id,
      expectedVersion: run.version,
      nextCursor: 1,
    });
    if (!advanced) throw new Error('expected advance');
    const opened = await openOrQueueWait(tx, {
      run: advanced,
      stepId: 'ask',
      promptKind: 'dm',
      now: NOW,
      queueCap: 3,
      post: new PostCommit(),
      log,
    });
    if (!opened.wait) throw new Error('expected wait');
    waitId = opened.wait.id;
    const id = randomUUID();
    await insertInFlight(tx, {
      id,
      runId,
      stepId: 'ask',
      cursorSeq: advanced.cursorSeq,
      sendKey: 'prompt',
      attempt: 1,
      channel: 'dm',
      renderedTextHash: 'hash',
      now: NOW,
    });
    await finishAttempt(tx, { id, status: 'succeeded', now: NOW });
  });
}
async function claimContext(): Promise<JobContext> {
  const [job] = await claim(db.db, {
    hooks: testDeadHooks,
    now: clock.now(),
    limit: 1,
    leaseMs: 60_000,
    log,
  });
  if (!job) throw new Error('expected job');
  const signal = new AbortController().signal;
  const result = await withTx(db.db, (tx) => activate(tx, job, clock, signal));
  if (result.status !== 'activated') throw new Error('expected activated job');
  return { job: { ...job, attempts: result.attempts }, body: job.body, signal, clock, log };
}
async function send(
  text: string | number | undefined,
  at = NOW,
  stale = false,
  eventId?: string,
): Promise<string> {
  const { events } = decodeWebhook(
    {
      object: 'instagram',
      entry: [
        {
          id: ACCOUNT,
          time: NOW.getTime() / 1000,
          messaging: [
            {
              sender: { id: SENDER },
              recipient: { id: ACCOUNT },
              timestamp: at.getTime(),
              message: {
                mid: randomUUID(),
                ...(text === undefined ? { attachments: [{ type: 'image' }] } : { text }),
              },
            },
          ],
        },
      ],
    },
    { receivedAt: clock.now(), newId: () => eventId ?? randomUUID() },
  );
  const first = events[0];
  if (!first) throw new Error('expected event');
  await withTx(db.db, (tx) => ingest(tx, events));
  const ctx = await claimContext();
  expect(ctx.job.kind).toBe('process_inbox');
  await createProcessInboxHandler(deps())(
    stale ? { ...ctx, job: { ...ctx.job, leaseToken: randomUUID() } } : ctx,
  );
  return first.id;
}
async function reroute(stale = false): Promise<void> {
  const now = clock.now();
  const aliasId = randomUUID();
  await withTx(db.db, (tx) =>
    enqueue(tx, {
      kind: 'reroute_unmatched',
      body: { waitId, aliasId },
      dedupeKey: rerouteKey(waitId, aliasId),
      accountId: ACCOUNT,
      envelope: { waitId, accountId: ACCOUNT },
      runAt: now,
      now,
    }),
  );
  const ctx = await claimContext();
  expect(ctx.job.kind).toBe('reroute_unmatched');
  await createRerouteUnmatchedHandler(deps())(
    stale ? { ...ctx, job: { ...ctx.job, leaseToken: randomUUID() } } : ctx,
  );
}
async function row(id: string) {
  return withTx(db.db, (tx) => getInboxEvent(tx, id));
}

describe('inbound DM routing', () => {
  it('leaves an input unmatched while cancellation protects its open wait', async () => {
    await seedWait();
    const run = await withTx(db.db, (tx) => getRun(tx, runId));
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
        accountId: ACCOUNT,
        envelope: { accountId: ACCOUNT },
        now: NOW,
        runAt: NOW,
      }),
    );
    const id = await send('lead@example.com');
    expect((await row(id))?.routingOutcome).toBe('unmatched');
    expect((await withTx(db.db, (tx) => getWait(tx, waitId)))?.status).toBe('open');
    expect((await withTx(db.db, (tx) => getRun(tx, runId)))?.cursorSeq).toBe(run.cursorSeq);
  });
  it('rejects malformed decoded message text without updating the contact', async () => {
    await expect(send(42)).rejects.toThrow('Invalid input');
    expect(
      await withTx(db.db, (tx) =>
        getLastInboundAt(tx, { platform: 'instagram', accountId: ACCOUNT, igsid: SENDER }),
      ),
    ).toBeNull();
    const event = await db.sql
      .selectFrom('inbox_events')
      .select(['routed_at', 'routing_outcome'])
      .executeTakeFirstOrThrow();
    expect(event).toEqual({ routed_at: null, routing_outcome: null });
  });
  it('records attachment-only messages without changing an open wait or replaying them', async () => {
    await seedWait();
    const before = await withTx(db.db, (tx) => getRun(tx, runId));
    const newer = new Date(NOW.getTime() + 1000);
    const id = await send(undefined, newer);
    expect(await row(id)).toMatchObject({ routedAt: NOW, routingOutcome: null });
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toEqual(before);
    expect(
      await withTx(db.db, (tx) =>
        getLastInboundAt(tx, { platform: 'instagram', accountId: ACCOUNT, igsid: SENDER }),
      ),
    ).toEqual(newer);
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(0);
    await reroute();
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect((await row(id))?.routingOutcome).toBeNull();
  });
  it('records attachment-only messages without a wait and keeps the latest inbound timestamp', async () => {
    const newer = new Date(NOW.getTime() + 1000);
    const first = await send(undefined, newer);
    const older = await send(undefined, new Date(NOW.getTime() - 1000));
    expect(await row(first)).toMatchObject({ routedAt: NOW, routingOutcome: null });
    expect(await row(older)).toMatchObject({ routedAt: NOW, routingOutcome: null });
    expect(
      await withTx(db.db, (tx) =>
        getLastInboundAt(tx, { platform: 'instagram', accountId: ACCOUNT, igsid: SENDER }),
      ),
    ).toEqual(newer);
    await seedWait();
    await reroute();
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
  });
  it('serializes a DM behind timeout on the sender key', async () => {
    await seedWait();
    const locked = Promise.withResolvers<number>();
    const proceed = Promise.withResolvers<void>();
    const timeout = withTx(db.db, async (tx) => {
      await lockSenderKey(tx, { platform: 'instagram', accountId: ACCOUNT, igsid: SENDER });
      const result = await sql<{ pid: number }>`select pg_backend_pid() as pid`.execute(sqlOf(tx));
      const pid = result.rows[0]?.pid;
      if (pid === undefined) throw new Error('missing backend pid');
      locked.resolve(pid);
      await proceed.promise;
      await closeWait(tx, {
        waitId,
        to: 'timed_out',
        endReason: 'timed_out',
        runEffect: { kind: 'end' },
        now: NOW,
        clock,
        promotion: deps().config.promotion,
        post: new PostCommit(),
        log,
      });
    });
    void timeout.catch((err: unknown) => locked.reject(err));
    const blocker = await locked.promise;
    const dm = send('buyer@example.com');
    try {
      const deadline = AbortSignal.timeout(5000);
      for (;;) {
        const result = await sql<{
          blocked: boolean;
        }>`select exists (select 1 from pg_stat_activity where ${blocker} = any(pg_blocking_pids(pid))) as blocked`.execute(
          db.sql,
        );
        if (result.rows[0]?.blocked) break;
        if (deadline.aborted) throw new Error('DM did not block behind timeout');
        await delay(10);
      }
    } finally {
      proceed.resolve();
      await Promise.allSettled([timeout, dm]);
    }
    await timeout;
    const id = await dm;
    expect((await row(id))?.routingOutcome).toBe('unmatched');
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'timed_out',
      endReason: 'timed_out',
    });
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toMatchObject({
      status: 'ended',
      endReason: 'timed_out',
    });
    expect(
      await db.sql.selectFrom('jobs').select('id').where('kind', '=', 'execute_step').execute(),
    ).toHaveLength(0);
  });

  it.each(['buyer@example.com', 'invalid'])(
    'leaves state untouched for a stale DM lease: %s',
    async (text) => {
      await seedWait();
      const before = await withTx(db.db, (tx) => getRun(tx, runId));
      const id = await send(text, NOW, true);
      expect(await row(id)).toMatchObject({ routedAt: null, routingOutcome: null });
      expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
        status: 'open',
        invalidCount: 0,
      });
      expect(await withTx(db.db, (tx) => getRun(tx, runId))).toEqual(before);
      expect(
        await withTx(db.db, (tx) =>
          getLastInboundAt(tx, { platform: 'instagram', accountId: ACCOUNT, igsid: SENDER }),
        ),
      ).toBeNull();
      expect(
        await db.sql
          .selectFrom('jobs')
          .select('id')
          .where('kind', 'in', ['execute_step', 'send_retry_prompt'])
          .execute(),
      ).toHaveLength(0);
    },
  );
  it('rolls back routing and releases the job on strict definition reparse failure', async () => {
    await seedWait();
    const run = await withTx(db.db, (tx) => getRun(tx, runId));
    if (!run) throw new Error('expected run');
    await db.sql
      .updateTable('automation_versions')
      .set({ definition: { schemaVersion: 999 } })
      .where('id', '=', run.automationVersionId)
      .execute();
    const before = (await metrics.definitionReparseFailuresTotal.get()).values[0]?.value ?? 0;
    const id = await send('buyer@example.com');
    expect(await row(id)).toMatchObject({ routedAt: null, routingOutcome: null });
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toEqual(run);
    expect(
      await withTx(db.db, (tx) =>
        getLastInboundAt(tx, { platform: 'instagram', accountId: ACCOUNT, igsid: SENDER }),
      ),
    ).toBeNull();
    expect(
      await db.sql
        .selectFrom('jobs')
        .select(['status', 'attempts', 'first_released_at', 'run_at'])
        .where('kind', '=', 'process_inbox')
        .executeTakeFirstOrThrow(),
    ).toMatchObject({
      status: 'queued',
      attempts: 0,
      first_released_at: NOW,
      run_at: new Date(NOW.getTime() + 300_000),
    });
    expect((await metrics.definitionReparseFailuresTotal.get()).values[0]?.value).toBe(before + 1);
  });
  it('reports a run and wait mismatch as an invariant failure', async () => {
    await seedWait();
    await db.sql.updateTable('runs').set({ cursor: 0 }).where('id', '=', runId).execute();
    const before = (await metrics.definitionReparseFailuresTotal.get()).values[0]?.value ?? 0;
    await expect(send('buyer@example.com')).rejects.toMatchObject({ name: 'WaitInvariantError' });
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({ status: 'open' });
    expect((await metrics.definitionReparseFailuresTotal.get()).values[0]?.value ?? 0).toBe(before);
  });

  it('saves a validated email and advances the run', async () => {
    await seedWait();
    const id = await send(' Buyer@EXAMPLE.COM ');
    expect((await row(id))?.routingOutcome).toBe('answered');
    expect((await withTx(db.db, (tx) => getWait(tx, waitId)))?.status).toBe('satisfied');
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toMatchObject({
      cursor: 2,
      context: { email: 'Buyer@example.com' },
    });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('dedupe_key')
        .where('kind', '=', 'execute_step')
        .execute(),
    ).toHaveLength(1);
  });
  it('sends two retries then expires on the third invalid response', async () => {
    await seedWait();
    const ids = [await send('no'), await send('still no'), await send('bad')];
    for (const id of ids) expect((await row(id))?.routingOutcome).toBe('invalid');
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'expired',
      endReason: 'invalid_exhausted',
      invalidCount: 3,
    });
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toMatchObject({
      status: 'ended',
      endReason: 'invalid_exhausted',
    });
    const retry = await db.sql
      .selectFrom('jobs')
      .select(['dedupe_key', 'account_id'])
      .where('kind', '=', 'send_retry_prompt')
      .orderBy('dedupe_key')
      .execute();
    expect(retry.map((job) => job.dedupe_key)).toEqual([`retry:${waitId}:1`, `retry:${waitId}:2`]);
    expect(retry.every((job) => job.account_id === ACCOUNT)).toBe(true);
  });
  it('keeps a pre-prompt message unmatched and does not lower last inbound time', async () => {
    await seedWait();
    const newer = await send('not-an-email', new Date(NOW.getTime() + 1000));
    const older = await send('buyer@example.com', new Date(NOW.getTime() - 5001));
    expect((await row(newer))?.routingOutcome).toBe('invalid');
    expect((await row(older))?.routingOutcome).toBe('unmatched');
    expect(
      await withTx(db.db, (tx) =>
        getLastInboundAt(tx, { platform: 'instagram', accountId: ACCOUNT, igsid: SENDER }),
      ),
    ).toEqual(new Date(NOW.getTime() + 1000));
  });
  it('marks a DM without an open wait unmatched', async () => {
    const id = await send('buyer@example.com');
    expect((await row(id))?.routingOutcome).toBe('unmatched');
  });
});

describe('replaying unmatched messages', () => {
  it('refunds repeated replay contention through the runner and succeeds after release', async () => {
    const attachment = await send(undefined, NOW);
    await db.sql
      .updateTable('inbox_events')
      .set({ routing_outcome: 'unmatched' })
      .where('id', '=', attachment)
      .execute();
    const answer = await send('buyer@example.com', new Date(NOW.getTime() + 1000));
    await seedWait();
    const aliasId = randomUUID();
    const enqueued = await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'reroute_unmatched',
        body: { waitId, aliasId },
        dedupeKey: rerouteKey(waitId, aliasId),
        accountId: ACCOUNT,
        envelope: { waitId, accountId: ACCOUNT },
        runAt: NOW,
        now: NOW,
      }),
    );
    if (enqueued.status !== 'enqueued') throw new Error('expected job');
    const jobId = enqueued.id;
    const ready = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const holder = withTx(db.db, async (tx) => {
      await sqlOf(tx)
        .selectFrom('inbox_events')
        .select('id')
        .where('id', '=', answer)
        .forUpdate()
        .executeTakeFirstOrThrow();
      ready.resolve();
      await release.promise;
    });
    void holder.catch((error: unknown) => ready.reject(error));
    await ready.promise;
    const runner = createRunner({
      hooks: testDeadHooks,
      db: db.db,
      clock,
      log,
      handlers: { reroute_unmatched: createRerouteUnmatchedHandler(deps()) },
      concurrency: 1,
      leaseMs: 60_000,
      heartbeatMs: 20_000,
      wallCapMs: 300_000,
      pollMinMs: 10,
      pollMaxMs: 50,
    });
    try {
      for (let i = 0; i < KIND_SPECS.reroute_unmatched.maxAttempts + 2; i++) {
        expect(await runner.runOnce()).toBe(1);
        const job = await db.sql
          .selectFrom('jobs')
          .select(['status', 'attempts', 'run_at', 'attempt_started'])
          .where('id', '=', jobId)
          .executeTakeFirstOrThrow();
        expect(job).toMatchObject({
          status: 'queued',
          attempts: 0,
          attempt_started: false,
          run_at: new Date(clock.now().getTime() + 5000),
        });
        expect((await row(attachment))?.routingOutcome).toBe('unmatched');
        expect((await withTx(db.db, (tx) => getWait(tx, waitId)))?.invalidCount).toBe(0);
        clock.advance(5000);
      }
    } finally {
      release.resolve();
      await holder;
    }
    expect(await runner.runOnce()).toBe(1);
    expect((await row(attachment))?.routingOutcome).toBeNull();
    expect((await row(answer))?.routingOutcome).toBe('answered');
    expect(
      await db.sql
        .selectFrom('jobs')
        .select(['status', 'attempts'])
        .where('id', '=', jobId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'done', attempts: 1 });
  });
  it('does not reschedule a replay whose lease changes after rollback', async () => {
    const answer = await send('buyer@example.com');
    await seedWait();
    const aliasId = randomUUID();
    await withTx(db.db, (tx) =>
      enqueue(tx, {
        kind: 'reroute_unmatched',
        body: { waitId, aliasId },
        dedupeKey: rerouteKey(waitId, aliasId),
        accountId: ACCOUNT,
        envelope: { waitId, accountId: ACCOUNT },
        runAt: NOW,
        now: NOW,
      }),
    );
    const ctx = await claimContext();
    const ready = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const holder = withTx(db.db, async (tx) => {
      await sqlOf(tx)
        .selectFrom('inbox_events')
        .select('id')
        .where('id', '=', answer)
        .forUpdate()
        .executeTakeFirstOrThrow();
      ready.resolve();
      await release.promise;
    });
    void holder.catch((error: unknown) => ready.reject(error));
    await ready.promise;
    const newToken = randomUUID();
    const original = jobResults.reschedule;
    const spy = vi.spyOn(jobResults, 'reschedule').mockImplementation(async (tx, lease, runAt) => {
      await db.sql
        .updateTable('jobs')
        .set({ lease_token: newToken })
        .where('id', '=', lease.id)
        .execute();
      return original(tx, lease, runAt);
    });
    try {
      await createRerouteUnmatchedHandler(deps())(ctx);
    } finally {
      spy.mockRestore();
      release.resolve();
      await holder;
    }
    expect(
      await db.sql
        .selectFrom('jobs')
        .select(['status', 'attempts', 'lease_token', 'attempt_started'])
        .where('id', '=', ctx.job.id)
        .executeTakeFirstOrThrow(),
    ).toMatchObject({
      status: 'running',
      attempts: 1,
      lease_token: newToken,
      attempt_started: true,
    });
    expect((await row(answer))?.routingOutcome).toBe('unmatched');
  });
  it('holds the replayed row until commit while retention waits', async () => {
    await send('buyer@example.com');
    await seedWait();
    const ready = Promise.withResolvers<number>();
    const release = Promise.withResolvers<void>();
    const replay = withTx(db.db, async (tx) => {
      await rerouteUnmatched(tx, deps(), waitId, new PostCommit());
      const result = await sql<{ pid: number }>`select pg_backend_pid() as pid`.execute(sqlOf(tx));
      const pid = result.rows[0]?.pid;
      if (pid === undefined) throw new Error('missing backend pid');
      ready.resolve(pid);
      await release.promise;
    });
    void replay.catch((error: unknown) => ready.reject(error));
    const pid = await ready.promise;
    const retention = withTx(
      db.db,
      (tx) => redactUnmatched(tx, { before: new Date(NOW.getTime() + 1), now: NOW, limit: 10 }),
      { statementTimeoutMs: 5000 },
    );
    try {
      const deadline = AbortSignal.timeout(3000);
      for (;;) {
        const result = await sql<{
          blocked: boolean;
        }>`select exists (select 1 from pg_stat_activity where ${pid} = any(pg_blocking_pids(pid))) as blocked`.execute(
          db.sql,
        );
        if (result.rows[0]?.blocked) break;
        if (deadline.aborted) throw new Error('retention did not wait for replay');
      }
    } finally {
      release.resolve();
      await Promise.allSettled([replay, retention]);
    }
    await replay;
    await retention;
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'satisfied',
      invalidCount: 0,
    });
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toMatchObject({
      context: { email: 'buyer@example.com' },
    });
  });
  it('rereads a candidate redacted after the initial list', async () => {
    const old = await send('old@example.com');
    await seedWait();
    const original = inboxEvents.listUnmatchedFromSender;
    const spy = vi
      .spyOn(inboxEvents, 'listUnmatchedFromSender')
      .mockImplementation(async (tx, params) => {
        const candidates = await original(tx, params);
        await withTx(db.db, (retentionTx) =>
          redactUnmatched(retentionTx, {
            before: new Date(NOW.getTime() + 1),
            now: NOW,
            limit: 10,
          }),
        );
        return candidates;
      });
    try {
      await withTx(db.db, (tx) => rerouteUnmatched(tx, deps(), waitId, new PostCommit()));
    } finally {
      spy.mockRestore();
    }
    expect(await row(old)).toMatchObject({ redactedAt: NOW, routingOutcome: 'unmatched' });
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect((await withTx(db.db, (tx) => getRun(tx, runId)))?.context).not.toHaveProperty('email');
  });
  it('rereads a candidate whose outcome changes after the initial list', async () => {
    const old = await send('old@example.com');
    await seedWait();
    const original = inboxEvents.listUnmatchedFromSender;
    const spy = vi
      .spyOn(inboxEvents, 'listUnmatchedFromSender')
      .mockImplementation(async (tx, params) => {
        const candidates = await original(tx, params);
        await db.sql
          .updateTable('inbox_events')
          .set({ routing_outcome: 'invalid' })
          .where('id', '=', old)
          .execute();
        return candidates;
      });
    try {
      await withTx(db.db, (tx) => rerouteUnmatched(tx, deps(), waitId, new PostCommit()));
    } finally {
      spy.mockRestore();
    }
    expect((await row(old))?.routingOutcome).toBe('invalid');
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect((await withTx(db.db, (tx) => getRun(tx, runId)))?.context).not.toHaveProperty('email');
  });
  it('retries replay when retention holds the event and rereads after redaction', async () => {
    const old = await send('old@example.com');
    await seedWait();
    let release!: () => void;
    let ready!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const locked = new Promise<void>((resolve) => {
      ready = resolve;
    });
    const retention = withTx(db.db, async (tx) => {
      await redactUnmatched(tx, { before: new Date(NOW.getTime() + 1), now: NOW, limit: 10 });
      ready();
      await held;
    });
    await locked;
    try {
      await expect(
        withTx(db.db, (tx) => rerouteUnmatched(tx, deps(), waitId, new PostCommit()), {
          statementTimeoutMs: 1000,
        }),
      ).rejects.toMatchObject({ code: '55P03' });
    } finally {
      release();
      await retention;
    }
    await withTx(db.db, (tx) => rerouteUnmatched(tx, deps(), waitId, new PostCommit()));
    expect(await row(old)).toMatchObject({ redactedAt: NOW, routingOutcome: 'unmatched' });
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect((await withTx(db.db, (tx) => getRun(tx, runId)))?.context).not.toHaveProperty('email');
  });
  it('skips a redacted unmatched message before a valid answer', async () => {
    const redacted = await send('old@example.com', NOW);
    await withTx(db.db, (tx) =>
      redactUnmatched(tx, { before: new Date(NOW.getTime() + 1), now: NOW, limit: 10 }),
    );
    const answer = await send('buyer@example.com', new Date(NOW.getTime() + 1000));
    await seedWait();
    await reroute();
    expect(await row(redacted)).toMatchObject({ routingOutcome: 'unmatched', redactedAt: NOW });
    expect((await row(answer))?.routingOutcome).toBe('answered');
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'satisfied',
      invalidCount: 0,
    });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(0);
  });
  it('skips a legacy unmatched attachment before a valid answer without retrying', async () => {
    const attachment = await send(undefined, NOW);
    await db.sql
      .updateTable('inbox_events')
      .set({ routing_outcome: 'unmatched' })
      .where('id', '=', attachment)
      .execute();
    const answer = await send('buyer@example.com', new Date(NOW.getTime() + 1000));
    await seedWait();
    await reroute();
    expect((await row(attachment))?.routingOutcome).toBeNull();
    expect((await row(answer))?.routingOutcome).toBe('answered');
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'satisfied',
      invalidCount: 0,
    });
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toMatchObject({
      context: { email: 'buyer@example.com' },
    });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(0);
  });
  it('does not reject a wait when replay contains only a legacy attachment', async () => {
    const attachment = await send(undefined);
    await db.sql
      .updateTable('inbox_events')
      .set({ routing_outcome: 'unmatched' })
      .where('id', '=', attachment)
      .execute();
    await seedWait();
    await reroute();
    expect((await row(attachment))?.routingOutcome).toBeNull();
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(0);
  });
  it('does nothing for a stale replay lease', async () => {
    const id = await send('buyer@example.com');
    await seedWait();
    const before = await withTx(db.db, (tx) => getRun(tx, runId));
    await reroute(true);
    expect((await row(id))?.routingOutcome).toBe('unmatched');
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'open',
      invalidCount: 0,
    });
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toEqual(before);
  });
  it('orders by event time despite reversed ingestion and includes the skew boundary', async () => {
    const later = await send('later@example.com', new Date(NOW.getTime() + 1000));
    const boundary = await send('boundary@example.com', new Date(NOW.getTime() - 5000));
    const old = await send('old@example.com', new Date(NOW.getTime() - 5001));
    await seedWait();
    await reroute();
    expect((await row(boundary))?.routingOutcome).toBe('answered');
    expect((await row(later))?.routingOutcome).toBe('unmatched');
    expect((await row(old))?.routingOutcome).toBe('unmatched');
  });
  it('uses event ID to break equal-time ties', async () => {
    const first = await send(
      'first@example.com',
      NOW,
      false,
      'ffffffff-ffff-4fff-8fff-ffffffffffff',
    );
    const second = await send(
      'second@example.com',
      NOW,
      false,
      '00000000-0000-4000-8000-000000000001',
    );
    await seedWait();
    await reroute();
    expect((await row(second))?.routingOutcome).toBe('answered');
    expect((await row(first))?.routingOutcome).toBe('unmatched');
  });
  it('leaves unmatched messages untouched when the wait has closed', async () => {
    const id = await send('unmatched@example.com');
    await seedWait();
    await send('winner@example.com');
    await reroute();
    expect((await row(id))?.routingOutcome).toBe('unmatched');
    expect((await withTx(db.db, (tx) => getWait(tx, waitId)))?.status).toBe('satisfied');
  });
  it('expires once on invalid-only replay at the retry limit', async () => {
    const first = await send('invalid');
    const second = await send('still invalid');
    await seedWait();
    await send('bad');
    await send('bad again');
    await reroute();
    expect((await row(first))?.routingOutcome).toBe('invalid');
    expect((await row(second))?.routingOutcome).toBe('invalid');
    expect(await withTx(db.db, (tx) => getWait(tx, waitId))).toMatchObject({
      status: 'expired',
      invalidCount: 3,
      endReason: 'invalid_exhausted',
    });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(2);
  });

  it('chooses the earliest valid message without sending a retry', async () => {
    const first = await send('invalid', new Date(NOW.getTime() + 1000));
    const winner = await send('winner@EXAMPLE.COM', new Date(NOW.getTime() + 2000));
    const later = await send('later@example.com', new Date(NOW.getTime() + 3000));
    await seedWait();
    await reroute();
    expect((await row(first))?.routingOutcome).toBe('invalid');
    expect((await row(winner))?.routingOutcome).toBe('answered');
    expect((await row(later))?.routingOutcome).toBe('unmatched');
    expect(await withTx(db.db, (tx) => getRun(tx, runId))).toMatchObject({
      context: { email: 'winner@example.com' },
    });
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(0);
  });
  it('sends only one retry for a batch with no valid message', async () => {
    const first = await send('invalid', new Date(NOW.getTime() + 1000));
    const second = await send('also invalid', new Date(NOW.getTime() + 2000));
    await seedWait();
    await reroute();
    expect((await row(first))?.routingOutcome).toBe('invalid');
    expect((await row(second))?.routingOutcome).toBe('invalid');
    expect((await withTx(db.db, (tx) => getWait(tx, waitId)))?.invalidCount).toBe(1);
    expect(
      await db.sql
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(1);
  });
});
