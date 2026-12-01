import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pino from 'pino';
import type { Logger } from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from '#db/automations';
import { sqlOf, withTx, type Tx } from '#db/connection';
import { upsertInboundContact } from '#db/contacts';
import type { PromptKind, RunEndReason, RunStatus, WaitEndReason } from '#db/enums';
import type { UserKey } from '#db/locks';
import { advanceRun, endRun, getRun, insertRun, type RunRecord } from '#db/runs';
import { getWait, type WaitRecord } from '#db/waits';
import { promptKey, stepKey } from '#jobs/kinds';
import { PostCommit } from '#shared/post-commit';
import { closeWait, type RunEffect } from './closer.ts';
import { openOrQueueWait } from './open-wait.ts';
import type { PromotionConfig } from './promotion.ts';
import { withRestart } from './user-lock.ts';

const ADR_0001_RACE =
  'ADR-0001: "Reply vs timeout on one wait leaves one outcome; two workers advancing one run: one wins the `version` CAS."';
const ADR_0002_PROMOTION =
  'ADR-0002: "whenever a wait closes, the closer promotes the oldest live `queued` wait of the user\'s resolved key, skipping waits of `cancelled` runs" ... "A promoted wait is opened (`opened_at`) and `send_prompt` is enqueued with `run_at = now + 30 s`"';
const ADR_0002_GUARD =
  'ADR-0002: "for `private_reply`, 7 days from `runs.trigger_comment_at` ...; for `dm`, 24 h from `contacts.last_inbound_at`. A wait failing its guard becomes `expired` (`end_reason = window_guard`), its run ends via `onTimeout`, and promotion continues."';
const ADR_0002_ANSWERED =
  'ADR-0002: "valid -> closer with `answered`, the value goes into the run context and the next step is enqueued"';
const ADR_0008_PAIRING =
  'ADR-0008 row 1: "for `ended`, `completed` (cursor moved past the last step), `timed_out`, `invalid_exhausted`, `queue_full`, `window_guard`, `policy_migration` ...; for `failed`, `send_failed` ... or `window_closed`; for `cancelled`, `cancelled`."';
const ADR_0002_CLOSER =
  'ADR-0002: "One closer in module `waits/` ... ends every wait. It sets status and `end_reason`, ends or advances the run and promotes, in one transaction under the user lock. ... Routers and jobs that meet an already closed wait do nothing."';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;
const DAY_MS = 24 * HOUR_MS;
const QUIET_MS = 30_000;
const SKEW_MS = 5_000;
const PROMOTION = { quietMs: QUIET_MS, skewMs: SKEW_MS } satisfies PromotionConfig;
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const QUEUE_CAP = 3;
const ACCT = 'acct-a';
const AUTHOR = 'u-1';
const STEP = 's1';
const KEY: UserKey = { platform: 'instagram', accountId: ACCT, igsid: AUTHOR };
const DEF = { steps: [{ id: STEP, type: 'collect_input' }] };
const PINO_INFO = 30;
const PINO_WARN = 40;
const silent = pino({ level: 'silent' });

type CloseInput = Omit<
  Parameters<typeof closeWait>[1],
  'now' | 'clock' | 'promotion' | 'post' | 'log'
>;
type JobRow = {
  kind: string;
  dedupe_key: string | null;
  account_id: string | null;
  run_at: Date;
  payload: unknown;
};

let tdb: TestDatabase;
let automationId: string;
let versionId: string;
let clock: FakeClock;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
  clock = new FakeClock(T0);
  const fx = await inTx((tx) =>
    createAutomation(tx, {
      id: randomUUID(),
      accountId: ACCT,
      name: 'Pricing',
      versionId: randomUUID(),
      definition: DEF,
      now: T0,
    }),
  );
  automationId = fx.automation.id;
  versionId = fx.version.id;
});

function inTx<TResult>(fn: (tx: Tx) => Promise<TResult>): Promise<TResult> {
  return withTx(tdb.db, fn);
}

function required<TValue>(value: TValue | null | undefined, what: string): TValue {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

// Each call is a minute later, so queued_at values never tie.
function tick(): Date {
  clock.advance(MINUTE_MS);
  return clock.now();
}

function capturingLogger(): { log: Logger; lines: Record<string, unknown>[] } {
  const lines: Record<string, unknown>[] = [];
  const log = pino(
    { level: 'debug' },
    {
      write: (line: string) => {
        lines.push(JSON.parse(line) as Record<string, unknown>);
      },
    },
  );
  return { log, lines };
}

async function seedRun(triggerCommentAt: Date = T0): Promise<RunRecord> {
  const id = randomUUID();
  const run = await inTx((tx) =>
    insertRun(tx, {
      id,
      automationId,
      automationVersionId: versionId,
      platform: 'instagram',
      accountId: ACCT,
      triggerCommentId: `c-${id}`,
      triggerParentCommentId: null,
      postId: 'p-1',
      contactIgsid: AUTHOR,
      triggerAuthorId: AUTHOR,
      triggerCommentAt,
      triggerKey: `ig:comment:${id}`,
      onceKey: null,
      now: T0,
    }),
  );
  return required(run, 'a new run');
}

// A run_moved here is a broken fixture, not a branch under test.
async function openOrQueue(
  run: RunRecord,
  expected: 'opened' | 'queued',
  promptKind: PromptKind = 'private_reply',
): Promise<WaitRecord> {
  const now = tick();
  const result = await inTx(async (tx) =>
    openOrQueueWait(tx, {
      run: required(await getRun(tx, run.id), `run ${run.id}`),
      stepId: STEP,
      promptKind,
      now,
      queueCap: QUEUE_CAP,
      post: new PostCommit(),
      log: silent,
    }),
  );
  if (result.outcome !== expected) {
    throw new Error(`expected outcome ${expected}, got ${result.outcome}`);
  }
  return required(result.wait, `the ${expected} wait`);
}

async function seedWait(
  expected: 'opened' | 'queued',
  {
    triggerCommentAt = T0,
    promptKind = 'private_reply',
  }: { triggerCommentAt?: Date; promptKind?: PromptKind } = {},
): Promise<{ run: RunRecord; wait: WaitRecord }> {
  const run = await seedRun(triggerCommentAt);
  return { run, wait: await openOrQueue(run, expected, promptKind) };
}

// withRestart may re-run the attempt, so each attempt gets its own PostCommit.
async function close(
  input: CloseInput,
  { now = clock.now(), log = silent }: { now?: Date; log?: Logger } = {},
): Promise<{ result: 'closed' | 'already_closed'; post: PostCommit }> {
  let post = new PostCommit();
  const result = await withRestart(tdb.db, (tx) => {
    post = new PostCommit();
    return closeWait(tx, { ...input, now, clock, promotion: PROMOTION, post, log });
  });
  return { result, post };
}

const END: RunEffect = { kind: 'end' };

function timeOut(waitId: string): CloseInput {
  return { waitId, to: 'timed_out', endReason: 'timed_out', runEffect: END };
}

async function readWait(id: string): Promise<WaitRecord> {
  return required(await inTx((tx) => getWait(tx, id)), `wait ${id}`);
}

async function readRun(id: string): Promise<RunRecord> {
  return required(await inTx((tx) => getRun(tx, id)), `run ${id}`);
}

function allJobs(): Promise<JobRow[]> {
  return tdb.sql
    .selectFrom('jobs')
    .select(['kind', 'dedupe_key', 'account_id', 'run_at', 'payload'])
    .orderBy('created_at')
    .orderBy('dedupe_key')
    .execute();
}

async function openWaitIds(): Promise<string[]> {
  const rows = await tdb.sql
    .selectFrom('waits')
    .select('id')
    .where('status', '=', 'open')
    .execute();
  return rows.map((r) => r.id);
}

async function setLastInbound(lastInboundAt: Date): Promise<void> {
  await inTx((tx) => upsertInboundContact(tx, { id: randomUUID(), key: KEY, lastInboundAt }));
}

async function snapshot(): Promise<unknown> {
  return {
    waits: await tdb.sql.selectFrom('waits').selectAll().orderBy('id').execute(),
    runs: await tdb.sql.selectFrom('runs').selectAll().orderBy('id').execute(),
    jobs: await tdb.sql.selectFrom('jobs').selectAll().orderBy('id').execute(),
  };
}

function expectPromotedPrompt(jobs: JobRow[], run: RunRecord, wait: WaitRecord, now: Date): void {
  expect(jobs.filter((j) => j.dedupe_key === promptKey(wait.id))).toEqual([
    {
      kind: 'send_prompt',
      dedupe_key: promptKey(wait.id),
      account_id: ACCT,
      run_at: new Date(now.getTime() + QUIET_MS),
      payload: {
        envelope: { runId: run.id, waitId: wait.id, accountId: ACCT },
        body: { waitId: wait.id },
      },
    },
  ]);
}

// Every party arrives before any proceeds, so both transactions are open at once.
function barrier(parties: number): () => Promise<void> {
  const go = Promise.withResolvers<void>();
  let arrived = 0;
  return async () => {
    arrived += 1;
    if (arrived >= parties) go.resolve();
    await go.promise;
  };
}

async function backendPid(tx: Tx): Promise<number> {
  const { rows } = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
  return required(rows[0], 'a backend pid').pid;
}

// Polls from a third connection; fails instead of hanging when A never blocks behind B.
async function waitUntilBlockedBy(
  pid: number,
  blockerPid: number,
  isSettled: () => boolean,
): Promise<void> {
  const signal = AbortSignal.timeout(BLOCK_DEADLINE_MS);
  for (;;) {
    if (isSettled()) throw new Error(`backend ${String(pid)} finished without blocking on B`);
    const { rows } = await sql<{
      pids: number[];
    }>`SELECT pg_blocking_pids(${pid}) AS pids`.execute(tdb.sql);
    if ((rows[0]?.pids ?? []).includes(blockerPid)) return;
    if (signal.aborted) {
      throw new Error(
        `backend ${String(pid)} was not blocked by ${String(blockerPid)} within ${String(BLOCK_DEADLINE_MS)} ms`,
      );
    }
    await delay(POLL_INTERVAL_MS);
  }
}

// B makes an uncommitted write; A, under withRestart, must block behind B before B commits.
async function raceBehindB<TResult>(
  holdB: (tx: Tx) => Promise<void>,
  attemptA: (tx: Tx) => Promise<TResult>,
): Promise<TResult> {
  const bPid = Promise.withResolvers<number>();
  const releaseB = Promise.withResolvers<void>();
  const b = inTx(async (tx) => {
    await holdB(tx);
    bPid.resolve(await backendPid(tx));
    await releaseB.promise;
  });
  void b.catch((err: unknown) => {
    bPid.reject(err);
  });
  const blocker = await bPid.promise;

  const aPid = Promise.withResolvers<number>();
  let aSettled = false;
  const a = withRestart(tdb.db, async (tx) => {
    aPid.resolve(await backendPid(tx));
    return attemptA(tx);
  });
  void a.then(
    () => {
      aSettled = true;
    },
    (err: unknown) => {
      aSettled = true;
      aPid.reject(err);
    },
  );

  try {
    await waitUntilBlockedBy(await aPid.promise, blocker, () => aSettled);
  } finally {
    releaseB.resolve();
    await Promise.allSettled([a, b]);
  }
  await b;
  return a;
}

describe(`${ADR_0001_RACE}`, () => {
  it('a satisfied close and a timed_out close of one wait in two concurrent transactions leave one outcome and one promotion', async () => {
    const { run, wait } = await seedWait('opened');
    const next = await seedWait('queued');
    const now = tick();
    const arrive = barrier(2);
    const racer = (input: CloseInput) => async (): Promise<'closed' | 'already_closed'> => {
      let post = new PostCommit();
      const result = await withRestart(tdb.db, async (tx) => {
        post = new PostCommit();
        await arrive();
        return closeWait(tx, { ...input, now, clock, promotion: PROMOTION, post, log: silent });
      });
      post.flush();
      return result;
    };

    const results = await Promise.all([
      racer({
        waitId: wait.id,
        to: 'satisfied',
        endReason: 'answered',
        runEffect: { kind: 'advance', hasNextStep: false },
      })(),
      racer(timeOut(wait.id))(),
    ]);

    expect([...results].sort()).toEqual(['already_closed', 'closed']);
    const closed = await readWait(wait.id);
    const ran = await readRun(run.id);
    // Whichever closer won, the wait and its run must tell the same story.
    expect([
      ['satisfied', 'answered', 'ended', 'completed'],
      ['timed_out', 'timed_out', 'ended', 'timed_out'],
    ]).toContainEqual([closed.status, closed.endReason, ran.status, ran.endReason]);
    expect(await openWaitIds()).toEqual([next.wait.id]);
    const prompts = (await allJobs()).filter((j) => j.dedupe_key === promptKey(next.wait.id));
    expect(prompts).toHaveLength(1);
  });

  it('two concurrent advanceRun calls on one run at the same version: exactly one wins the CAS', async () => {
    const run = await seedRun();
    const arrive = barrier(2);
    const advance = (): Promise<RunRecord | null> =>
      inTx(async (tx) => {
        await arrive();
        return advanceRun(tx, {
          id: run.id,
          expectedVersion: run.version,
          nextCursor: run.cursor + 1,
        });
      });

    const results = await Promise.all([advance(), advance()]);

    expect(results.filter((r) => r !== null)).toHaveLength(1);
    expect(await readRun(run.id)).toMatchObject({
      version: run.version + 1,
      cursorSeq: run.cursorSeq + 1,
      cursor: run.cursor + 1,
    });
  });

  it("a run CAS lost to another writer still closes the wait, leaves the run at the other writer's version and warns only after commit", async () => {
    const { run, wait } = await seedWait('opened');
    const now = tick();
    const { log, lines } = capturingLogger();
    let post = new PostCommit();

    // B holds no user lock, only the row lock of its uncommitted CAS, so A's run CAS loses to it.
    const result = await raceBehindB(
      async (tx) => {
        required(
          await advanceRun(tx, {
            id: run.id,
            expectedVersion: run.version,
            nextCursor: run.cursor + 1,
          }),
          'the other writer CAS',
        );
      },
      (tx) => {
        post = new PostCommit();
        return closeWait(tx, { ...timeOut(wait.id), now, clock, promotion: PROMOTION, post, log });
      },
    );

    expect(result).toBe('closed');
    expect(await readWait(wait.id)).toMatchObject({ status: 'timed_out', endReason: 'timed_out' });
    expect(await readRun(run.id)).toMatchObject({
      status: 'active',
      endReason: null,
      endedAt: null,
      version: run.version + 1,
    });
    expect(lines).toEqual([]);
    post.flush();
    expect(lines.filter((l) => l['level'] === PINO_WARN)).not.toHaveLength(0);
  });
});

describe(`${ADR_0002_PROMOTION}`, () => {
  it('closing the open wait promotes the oldest queued wait of a live run, skips a cancelled run, and enqueues send_prompt at now + 30 s', async () => {
    const first = await seedWait('opened');
    const cancelled = await seedWait('queued');
    const oldestLive = await seedWait('queued');
    const younger = await seedWait('queued');
    await inTx(async (tx) =>
      required(
        await endRun(tx, {
          id: cancelled.run.id,
          expectedVersion: cancelled.run.version,
          status: 'cancelled',
          endReason: 'cancelled',
          now: clock.now(),
        }),
        'the cancel CAS',
      ),
    );
    const now = tick();

    const { result } = await close(timeOut(first.wait.id), { now });

    expect(result).toBe('closed');
    expect(await readWait(oldestLive.wait.id)).toMatchObject({ status: 'open', openedAt: now });
    expect(await openWaitIds()).toEqual([oldestLive.wait.id]);
    expect((await readWait(cancelled.wait.id)).status).not.toBe('open');
    expect(await readWait(younger.wait.id)).toMatchObject({ status: 'queued', openedAt: null });
    const jobs = await allJobs();
    expectPromotedPrompt(jobs, oldestLive.run, oldestLive.wait, now);
    expect(jobs.filter((j) => j.dedupe_key === promptKey(cancelled.wait.id))).toEqual([]);
    expect(jobs.filter((j) => j.dedupe_key === promptKey(younger.wait.id))).toEqual([]);
  });

  it('closing a queued wait while the key still has an open wait promotes nothing', async () => {
    const first = await seedWait('opened');
    const leaving = await seedWait('queued');
    const staying = await seedWait('queued');
    const jobsBefore = await allJobs();

    const { result } = await close(
      { waitId: leaving.wait.id, to: 'cancelled', endReason: 'cancelled', runEffect: END },
      { now: tick() },
    );

    expect(result).toBe('closed');
    expect(await openWaitIds()).toEqual([first.wait.id]);
    expect(await readWait(staying.wait.id)).toMatchObject({ status: 'queued', openedAt: null });
    expect(await allJobs()).toEqual(jobsBefore);
  });

  it('log lines reach the logger only after post.flush, and a discarded attempt reports nothing', async () => {
    const first = await seedWait('opened');
    await seedWait('queued');
    const { log, lines } = capturingLogger();

    const rolledBack = new PostCommit();
    await expect(
      inTx(async (tx) => {
        await closeWait(tx, {
          ...timeOut(first.wait.id),
          now: clock.now(),
          clock,
          promotion: PROMOTION,
          post: rolledBack,
          log,
        });
        throw new Error('roll back');
      }),
    ).rejects.toThrow('roll back');
    rolledBack.discard();
    rolledBack.flush();
    expect(lines).toEqual([]);
    expect((await readWait(first.wait.id)).status).toBe('open');

    const { result, post } = await close(timeOut(first.wait.id), { now: tick(), log });

    expect(result).toBe('closed');
    expect(lines).toEqual([]);
    post.flush();
    expect(lines.filter((l) => l['level'] === PINO_INFO)).not.toHaveLength(0);
  });
});

describe(`${ADR_0002_GUARD}`, () => {
  async function expectWindowGuarded(
    guarded: { run: RunRecord; wait: WaitRecord },
    now: Date,
  ): Promise<void> {
    expect(await readWait(guarded.wait.id)).toMatchObject({
      status: 'expired',
      endReason: 'window_guard',
    });
    expect(await readRun(guarded.run.id)).toMatchObject({
      status: 'ended',
      endReason: 'window_guard',
      endedAt: now,
    });
    const prompts = (await allJobs()).filter((j) => j.dedupe_key === promptKey(guarded.wait.id));
    expect(prompts).toEqual([]);
  }

  it('a private_reply wait past 7 days from trigger_comment_at is expired/window_guard and promotion continues to the next', async () => {
    const first = await seedWait('opened');
    const stale = await seedWait('queued', {
      triggerCommentAt: new Date(T0.getTime() - 8 * DAY_MS),
    });
    const live = await seedWait('queued');
    const now = tick();

    await close(timeOut(first.wait.id), { now });

    await expectWindowGuarded(stale, now);
    expect(await openWaitIds()).toEqual([live.wait.id]);
    expectPromotedPrompt(await allJobs(), live.run, live.wait, now);
  });

  it('closes multiple expired queued waits and promotes the next in one transaction', async () => {
    const first = await seedWait('opened');
    const staleA = await seedWait('queued', {
      triggerCommentAt: new Date(T0.getTime() - 8 * DAY_MS),
    });
    const staleB = await seedWait('queued', {
      triggerCommentAt: new Date(T0.getTime() - 9 * DAY_MS),
    });
    const live = await seedWait('queued');
    const now = tick();
    const post = new PostCommit();

    await expect(
      inTx(async (tx) => {
        await closeWait(tx, {
          ...timeOut(first.wait.id),
          now,
          clock,
          promotion: PROMOTION,
          post,
          log: silent,
        });
        throw new Error('rollback promotion');
      }),
    ).rejects.toThrow('rollback promotion');
    post.discard();
    expect((await readWait(first.wait.id)).status).toBe('open');
    expect((await readWait(staleA.wait.id)).status).toBe('queued');
    expect((await readWait(staleB.wait.id)).status).toBe('queued');
    expect((await readRun(staleA.run.id)).status).toBe('active');
    expect((await readRun(staleB.run.id)).status).toBe('active');

    await close(timeOut(first.wait.id), { now });
    await expectWindowGuarded(staleA, now);
    await expectWindowGuarded(staleB, now);
    expect(await openWaitIds()).toEqual([live.wait.id]);
    expectPromotedPrompt(await allJobs(), live.run, live.wait, now);
  });

  it('a dm wait past 24 h from contacts.last_inbound_at is expired/window_guard and promotion continues to the next', async () => {
    await setLastInbound(new Date(T0.getTime() - 25 * HOUR_MS));
    const first = await seedWait('opened');
    const stale = await seedWait('queued', { promptKind: 'dm' });
    const live = await seedWait('queued');
    const now = tick();

    await close(timeOut(first.wait.id), { now });

    await expectWindowGuarded(stale, now);
    expect(await openWaitIds()).toEqual([live.wait.id]);
    expectPromotedPrompt(await allJobs(), live.run, live.wait, now);
  });

  it('a dm wait with no last_inbound_at has no 24 h window, so it is expired/window_guard and promotion continues', async () => {
    const first = await seedWait('opened');
    const noWindow = await seedWait('queued', { promptKind: 'dm' });
    const live = await seedWait('queued');
    const now = tick();

    await close(timeOut(first.wait.id), { now });

    await expectWindowGuarded(noWindow, now);
    expect(await openWaitIds()).toEqual([live.wait.id]);
    expectPromotedPrompt(await allJobs(), live.run, live.wait, now);
  });

  it('a dm wait inside 24 h from last_inbound_at is promoted', async () => {
    const first = await seedWait('opened');
    const dm = await seedWait('queued', { promptKind: 'dm' });
    const now = tick();
    await setLastInbound(new Date(now.getTime() - HOUR_MS));

    await close(timeOut(first.wait.id), { now });

    expect(await readWait(dm.wait.id)).toMatchObject({ status: 'open', openedAt: now });
    expectPromotedPrompt(await allJobs(), dm.run, dm.wait, now);
  });

  // The skew margin shrinks each window: an age of exactly limit - skew already fails.
  it.each<[PromptKind, string, number, string, number, 'open' | 'expired']>([
    ['private_reply', '7 days', 7 * DAY_MS, 'the 5 s skew', SKEW_MS, 'expired'],
    ['private_reply', '7 days', 7 * DAY_MS, '1 ms more than the skew', SKEW_MS + 1, 'open'],
    ['dm', '24 h', DAY_MS, 'the 5 s skew', SKEW_MS, 'expired'],
    ['dm', '24 h', DAY_MS, '1 ms more than the skew', SKEW_MS + 1, 'open'],
  ])(
    'a %s wait aged %s minus %s is left %s',
    async (promptKind, _limit, limitMs, _margin, marginMs, expected) => {
      const now = new Date(T0.getTime() + HOUR_MS);
      const reference = new Date(now.getTime() - (limitMs - marginMs));
      if (promptKind === 'dm') await setLastInbound(reference);
      const first = await seedWait('opened');
      const edge = await seedWait('queued', {
        promptKind,
        triggerCommentAt: promptKind === 'private_reply' ? reference : T0,
      });

      clock.set(now);
      await close(timeOut(first.wait.id), { now });

      expect((await readWait(edge.wait.id)).status).toBe(expected);
    },
  );
});

describe(`${ADR_0002_ANSWERED}`, () => {
  it('answered with a next step writes runs.context.<saveAs>, advances the cursor and enqueues execute_step at now', async () => {
    const { run, wait } = await seedWait('opened');
    const now = tick();

    const { result } = await close(
      {
        waitId: wait.id,
        to: 'satisfied',
        endReason: 'answered',
        runEffect: {
          kind: 'advance',
          hasNextStep: true,
          contextSet: { key: 'email', value: 'a@example.com' },
        },
      },
      { now },
    );

    expect(result).toBe('closed');
    expect(await readWait(wait.id)).toMatchObject({ status: 'satisfied', endReason: 'answered' });
    const advanced = await readRun(run.id);
    expect(advanced).toMatchObject({
      status: 'active',
      endReason: null,
      cursor: run.cursor + 1,
      cursorSeq: run.cursorSeq + 1,
      context: { email: 'a@example.com' },
    });
    const steps = (await allJobs()).filter((j) => j.kind === 'execute_step');
    expect(steps).toEqual([
      {
        kind: 'execute_step',
        dedupe_key: stepKey(run.id, advanced.cursorSeq),
        account_id: ACCT,
        run_at: now,
        payload: {
          envelope: { runId: run.id, accountId: ACCT },
          body: { runId: run.id, cursorSeq: advanced.cursorSeq },
        },
      },
    ]);
  });

  it('answered on the last step ends the run ended/completed with the value saved and enqueues no step', async () => {
    const { run, wait } = await seedWait('opened');
    const now = tick();

    await close(
      {
        waitId: wait.id,
        to: 'satisfied',
        endReason: 'answered',
        runEffect: {
          kind: 'advance',
          hasNextStep: false,
          contextSet: { key: 'email', value: 'a@example.com' },
        },
      },
      { now },
    );

    expect(await readRun(run.id)).toMatchObject({
      status: 'ended',
      endReason: 'completed',
      endedAt: now,
      context: { email: 'a@example.com' },
    });
    expect((await allJobs()).filter((j) => j.kind === 'execute_step')).toEqual([]);
  });
});

describe(`${ADR_0008_PAIRING}`, () => {
  it.each<
    [
      'timed_out' | 'expired' | 'cancelled',
      WaitEndReason,
      Exclude<RunStatus, 'active'>,
      RunEndReason,
    ]
  >([
    ['timed_out', 'timed_out', 'ended', 'timed_out'],
    ['expired', 'invalid_exhausted', 'ended', 'invalid_exhausted'],
    ['expired', 'window_guard', 'ended', 'window_guard'],
    ['expired', 'policy_migration', 'ended', 'policy_migration'],
    ['expired', 'send_failed', 'failed', 'send_failed'],
    ['expired', 'window_closed', 'failed', 'window_closed'],
    ['cancelled', 'cancelled', 'cancelled', 'cancelled'],
  ])('a wait closed %s/%s ends its run %s/%s', async (to, endReason, runStatus, runEndReason) => {
    const { run, wait } = await seedWait('opened');
    const now = tick();

    const { result } = await close({ waitId: wait.id, to, endReason, runEffect: END }, { now });

    expect(result).toBe('closed');
    expect(await readWait(wait.id)).toMatchObject({ status: to, endReason });
    expect(await readRun(run.id)).toMatchObject({
      status: runStatus,
      endReason: runEndReason,
      endedAt: now,
    });
  });
});

describe(`${ADR_0002_CLOSER}`, () => {
  it("a second close of a closed wait returns 'already_closed' and writes nothing", async () => {
    const { wait } = await seedWait('opened');
    await close(timeOut(wait.id), { now: tick() });
    const before = await snapshot();

    const { result } = await close(
      {
        waitId: wait.id,
        to: 'satisfied',
        endReason: 'answered',
        runEffect: {
          kind: 'advance',
          hasNextStep: true,
          contextSet: { key: 'email', value: 'late@example.com' },
        },
      },
      { now: tick() },
    );

    expect(result).toBe('already_closed');
    expect(await snapshot()).toEqual(before);
  });

  it('a status and end_reason pair outside the wait diagram is rejected and the wait stays open', async () => {
    const { run, wait } = await seedWait('opened');

    await expect(
      close({ waitId: wait.id, to: 'satisfied', endReason: 'timed_out', runEffect: END }),
    ).rejects.toThrow(RangeError);

    expect(await readWait(wait.id)).toMatchObject({ status: 'open', endReason: null });
    expect(await readRun(run.id)).toMatchObject({ status: 'active', version: run.version });
  });
});
