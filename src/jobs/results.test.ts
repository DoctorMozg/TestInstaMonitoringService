import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { sqlOf, withTx, type Tx } from '#db/connection';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { KIND_SPECS, backoffMs, type JobKind } from './kinds.ts';
import type {
  ClaimedJob,
  DeadJobInfo,
  FencedResult,
  JobEnvelope,
  JobLease,
  OnDeadHook,
} from './port.ts';
import { enqueue } from './enqueue.ts';
import { listDead, registerOnDead } from './dead.ts';
import { claim } from './claim.ts';
import { activate } from './activate.ts';
import { complete, fail, release, reschedule } from './results.ts';
import { heartbeat } from './heartbeat.ts';

// The onDead registry is process-global with no reset: subscription_check is registered once in
// beforeAll, and send_retry_prompt is never registered so its dead mark always rejects.

const ADR_0001_ATTEMPTS =
  'ADR-0001: "`reschedule` leaves `attempts` as before claim; `fail` keeps the claim\'s increment; `retryDead` resets to `queued` with `attempts = 0`; `onDead` runs in the marking transaction."';
const ADR_0008_ROW_10 = 'ADR-0008: "`subscription_check` reaches `dead` after 3 attempts"';
const ADR_0001_FENCING =
  'ADR-0001: "Fencing: a stale holder\'s `complete`, `fail`, `reschedule` and step-result write affect 0 rows."';
const ADR_0001_HEARTBEAT =
  'ADR-0001 `heartbeat(token)`: "extends `lease_until` while the job runs, same fencing"';
const ADR_0001_UNKNOWN =
  'ADR-0001: "Unknown kind or version: released with `reschedule(+5 min)` and logged, not dead-lettered, so a mixed-version rollout loses nothing. `first_released_at` is set on the first release and cleared on any successful handling; 24 h after it the job goes `dead` with `last_error = unknown_payload_v` and an alert, and shows in `listDead`."';
const ADR_0008_POST_COMMIT =
  'ADR-0008: "Event counters are incremented after the transaction commits, so a rolled-back transition is never counted."';
const ADR_0001_SEND_DEAD = 'ADR-0001: "A dead send job settles its step through `onDead`"';
const ADR_0001_TIME =
  'ADR-0001: "Time: all comparisons take `$now` from the injected `Clock` as a bound parameter, and every timestamp column is written from it"';

const T0 = new Date('2026-01-01T12:00:00.000Z');
const LEASE_MS = 60_000;
const MINUTE_MS = 60_000;
const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;
const RELEASE_DELAY_MS = 5 * MINUTE_MS;
const ACCT_A = 'acct-a';
const UNKNOWN_PAYLOAD_V = 'unknown_payload_v';
const INVALID_DATE = new Date('not a date');

const BODIES = {
  process_inbox: { inboxEventId: 'ev-1' },
  subscription_check: { accountId: ACCT_A },
  send_retry_prompt: { waitId: 'w-1', invalidCount: 1 },
} as const satisfies Partial<Record<JobKind, unknown>>;
type TestKind = keyof typeof BODIES;

type DeadOutcome = Awaited<ReturnType<typeof fail>>;

let tdb: TestDatabase;
let clock: FakeClock;
const silentLog = pino({ level: 'silent' });
const hookCalls: Array<{
  job: DeadJobInfo;
  now: Date;
  statusInTx: string;
  deadCountInHook: number;
}> = [];

async function deadCount(kind: string, reason: string): Promise<number> {
  const { values } = await metrics.jobsDeadTotal.get();
  return values.find((v) => v.labels.kind === kind && v.labels.reason === reason)?.value ?? 0;
}

const recordingHook: OnDeadHook = async (tx, job, now) => {
  const row = await sqlOf(tx)
    .selectFrom('jobs')
    .select('status')
    .where('id', '=', job.id)
    .executeTakeFirstOrThrow();
  // Read inside the marking transaction, so a counter bumped before commit shows up here.
  const deadCountInHook = await deadCount(job.kind, 'max_attempts');
  hookCalls.push({ job, now, statusInTx: row.status, deadCountInHook });
};

beforeAll(async () => {
  tdb = await startTestDatabase();
  registerOnDead(testDeadHooks, 'subscription_check', recordingHook);
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
  hookCalls.length = 0;
  clock = new FakeClock(T0);
});

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

// Mirrors a handler's result transaction: counters collected during it fire only after commit.
async function committed<T>(fn: (tx: Tx, post: PostCommit) => Promise<T>): Promise<T> {
  const post = new PostCommit();
  const out = await withTx(tdb.db, (tx) => fn(tx, post));
  post.flush();
  return out;
}

class Rollback extends Error {}

async function rolledBack<T>(fn: (tx: Tx, post: PostCommit) => Promise<T>): Promise<T> {
  const post = new PostCommit();
  const results: T[] = [];
  const attempt = withTx(tdb.db, async (tx) => {
    results.push(await fn(tx, post));
    throw new Rollback('caller rolls back');
  });
  await expect(attempt).rejects.toBeInstanceOf(Rollback);
  post.discard();
  return required(results[0], 'the result inside the rolled-back transaction');
}

async function enqueueJob(kind: TestKind, envelope: JobEnvelope = {}): Promise<string> {
  const res = await inTx((tx) =>
    enqueue(tx, {
      kind,
      body: BODIES[kind],
      dedupeKey: `test:${randomUUID()}`,
      accountId: ACCT_A,
      runAt: clock.now(),
      now: clock.now(),
      envelope: { accountId: ACCT_A, ...envelope },
    }),
  );
  if (res.status !== 'enqueued') throw new Error(`expected enqueued, got ${res.status}`);
  return res.id;
}

// Test-only setup: stands for earlier failed attempts without replaying them.
async function setAttempts(id: string, attempts: number): Promise<void> {
  await tdb.sql.updateTable('jobs').set({ attempts }).where('id', '=', id).execute();
}

function claimBatch(limit: number): Promise<ClaimedJob[]> {
  return claim(tdb.db, {
    hooks: testDeadHooks,
    now: clock.now(),
    limit,
    leaseMs: LEASE_MS,
    log: silentLog,
  });
}

async function activateReservation(job: ClaimedJob): Promise<ClaimedJob> {
  const result = await inTx((tx) =>
    activate(tx, { id: job.id, leaseToken: job.leaseToken }, clock, new AbortController().signal),
  );
  if (result.status !== 'activated') throw new Error(`activation failed: ${result.status}`);
  return { ...job, attempts: result.attempts };
}

async function claimAndActivateJob(id: string): Promise<ClaimedJob> {
  const got = await claimBatch(10);
  const reservation = required(
    got.find((j) => j.id === id),
    `a reservation of ${id}`,
  );
  return activateReservation(reservation);
}

function leaseOf(job: ClaimedJob): JobLease {
  return { id: job.id, leaseToken: job.leaseToken };
}

function jobRow(id: string) {
  return tdb.sql.selectFrom('jobs').selectAll().where('id', '=', id).executeTakeFirstOrThrow();
}

function at(base: Date, ms: number): Date {
  return new Date(base.getTime() + ms);
}

function failNow(lease: JobLease, message: string, runAt?: Date) {
  return (tx: Tx, post: PostCommit): Promise<DeadOutcome> =>
    fail(
      tx,
      lease,
      { message },
      runAt === undefined
        ? { now: clock.now(), post, hooks: testDeadHooks }
        : { now: clock.now(), runAt, post, hooks: testDeadHooks },
    );
}

function releaseNow(lease: JobLease) {
  return (tx: Tx, post: PostCommit): Promise<DeadOutcome> =>
    release(tx, lease, { hooks: testDeadHooks, now: clock.now(), post });
}

// Claims a job twice across an expired lease, so the first token is stale and the second current.
async function staleAndCurrent(
  kind: TestKind,
): Promise<{ id: string; stale: JobLease; current: JobLease }> {
  const id = await enqueueJob(kind);
  const first = await claimAndActivateJob(id);
  clock.advance(LEASE_MS + 1);
  const second = await claimAndActivateJob(id);
  return { id, stale: leaseOf(first), current: leaseOf(second) };
}

describe(`${ADR_0001_ATTEMPTS}`, () => {
  it('reschedule gives back the attempt taken at activation and moves run_at', async () => {
    const id = await enqueueJob('process_inbox');
    await setAttempts(id, 2);
    const job = await claimAndActivateJob(id);
    expect(job.attempts).toBe(3);
    const runAt = at(clock.now(), 10 * MINUTE_MS);

    const result = await committed((tx) => reschedule(tx, leaseOf(job), runAt));

    expect(result).toBe('ok');
    expect(await jobRow(id)).toMatchObject({
      status: 'queued',
      attempts: 2,
      run_at: runAt,
      lease_token: null,
      lease_until: null,
      finished_at: null,
    });
  });

  it('fail below max_attempts keeps the attempt, stores the message and requeues within backoffMs(attempts)', async () => {
    const count = 20;
    const attempts = 8;
    expect(attempts).toBeLessThan(KIND_SPECS.process_inbox.maxAttempts);
    const ids: string[] = [];
    for (let i = 0; i < count; i++) {
      const id = await enqueueJob('process_inbox');
      await setAttempts(id, attempts - 1);
      ids.push(id);
    }
    const reservations = await claimBatch(count);
    expect(reservations.map((j) => j.attempts)).toEqual(
      Array.from({ length: count }, () => attempts - 1),
    );
    const jobs = await Promise.all(reservations.map(activateReservation));
    expect(jobs.map((j) => j.attempts)).toEqual(Array.from({ length: count }, () => attempts));
    clock.advance(1_000);
    const failedAt = clock.now();

    for (const job of jobs) {
      const out = await committed(failNow(leaseOf(job), 'TypeError: boom'));
      expect(out).toEqual({ result: 'ok' });
    }

    const delays: number[] = [];
    for (const id of ids) {
      const row = await jobRow(id);
      expect(row).toMatchObject({
        status: 'queued',
        attempts,
        last_error: 'TypeError: boom',
        lease_token: null,
        lease_until: null,
        finished_at: null,
      });
      delays.push(row.run_at.getTime() - failedAt.getTime());
    }
    // Full jitter: each delay is in [0, ceiling(attempts)]; 20 draws all under ceiling(attempts - 1)
    // has odds 2^-20, so a backoff keyed on the pre-claim count (or none at all) fails here.
    for (const d of delays) {
      expect(d).toBeGreaterThanOrEqual(0);
      expect(d).toBeLessThanOrEqual(backoffMs(attempts, () => 1));
    }
    expect(delays.some((d) => d > backoffMs(attempts - 1, () => 1))).toBe(true);
    expect(Math.max(...delays)).toBeGreaterThan(0);
  });

  it('fail with an explicit runAt requeues at exactly that time', async () => {
    const id = await enqueueJob('process_inbox');
    const job = await claimAndActivateJob(id);
    const runAt = at(clock.now(), 42 * MINUTE_MS);

    const out = await committed(failNow(leaseOf(job), 'Error: ambiguous send', runAt));

    expect(out.result).toBe('ok');
    expect(out.dead).toBeUndefined();
    expect(await jobRow(id)).toMatchObject({ status: 'queued', attempts: 1, run_at: runAt });
  });

  it('fail at max_attempts returns dead, keeps the attempt and runs the onDead hook inside the marking transaction', async () => {
    const max = KIND_SPECS.subscription_check.maxAttempts;
    const id = await enqueueJob('subscription_check', { runId: 'r-1' });
    await setAttempts(id, max - 1);
    const job = await claimAndActivateJob(id);
    expect(job.attempts).toBe(max);
    const before = await deadCount('subscription_check', 'max_attempts');
    const failedAt = clock.now();

    const out = await committed(failNow(leaseOf(job), 'Error: still failing'));

    expect(out.result).toBe('ok');
    expect(required(out.dead, 'the dead info')).toMatchObject({
      id,
      kind: 'subscription_check',
      reason: 'max_attempts',
      lastError: 'Error: still failing',
      dedupeKey: job.dedupeKey,
      accountId: ACCT_A,
      envelope: { runId: 'r-1', accountId: ACCT_A },
    });
    expect(await jobRow(id)).toMatchObject({
      status: 'dead',
      attempts: max,
      last_error: 'Error: still failing',
      finished_at: failedAt,
      lease_token: null,
      lease_until: null,
    });
    expect(hookCalls).toHaveLength(1);
    const call = required(hookCalls[0], 'the onDead call');
    expect(call.job).toMatchObject({ id, lastError: 'Error: still failing' });
    expect(call.now).toEqual(failedAt);
    // The hook saw its own uncommitted dead mark and no counter increment yet.
    expect(call.statusInTx).toBe('dead');
    expect(call.deadCountInHook).toBe(before);
    expect(await deadCount('subscription_check', 'max_attempts')).toBe(before + 1);
  });

  // Simulate a previously activated row whose persisted attempt count reached or exceeded its budget.
  it.each([
    { what: 'at max_attempts', priorAttempts: 1 },
    { what: 'past max_attempts', priorAttempts: 0 },
  ])(
    'fail with an explicit runAt on a job $what still returns dead and runs the onDead hook once',
    async ({ priorAttempts }) => {
      const max = KIND_SPECS.subscription_check.maxAttempts;
      const id = await enqueueJob('subscription_check');
      await setAttempts(id, max - 1);
      const activated = await claimAndActivateJob(id);
      const attempts = max + 1 - priorAttempts;
      await setAttempts(id, attempts);
      const job = { ...activated, attempts };
      expect(job.attempts).toBe(attempts);
      const before = await deadCount('subscription_check', 'max_attempts');
      const failedAt = clock.now();
      const runAt = at(failedAt, 42 * MINUTE_MS);

      const out = await committed(failNow(leaseOf(job), 'Error: ambiguous send', runAt));

      expect(out.result).toBe('ok');
      expect(required(out.dead, 'the dead info')).toMatchObject({
        id,
        reason: 'max_attempts',
        lastError: 'Error: ambiguous send',
      });
      expect(await jobRow(id)).toMatchObject({
        status: 'dead',
        attempts: job.attempts,
        last_error: 'Error: ambiguous send',
        finished_at: failedAt,
        lease_token: null,
        lease_until: null,
      });
      expect(hookCalls.map((c) => ({ id: c.job.id, statusInTx: c.statusInTx }))).toStrictEqual([
        { id, statusInTx: 'dead' },
      ]);
      expect(required(hookCalls[0], 'the onDead call').deadCountInHook).toBe(before);
      expect(await deadCount('subscription_check', 'max_attempts')).toBe(before + 1);
    },
  );

  it('an active job whose attempts exceed its budget also goes dead on fail', async () => {
    const max = KIND_SPECS.process_inbox.maxAttempts;
    const id = await enqueueJob('process_inbox');
    await setAttempts(id, max - 1);
    const activated = await claimAndActivateJob(id);
    await setAttempts(id, max + 1);
    const job = { ...activated, attempts: max + 1 };
    expect(job.attempts).toBe(max + 1);

    const out = await committed(failNow(leaseOf(job), 'Error: over budget'));

    expect(required(out.dead, 'the dead info').reason).toBe('max_attempts');
    expect(await jobRow(id)).toMatchObject({ status: 'dead', attempts: max + 1 });
  });
});

describe(`${ADR_0008_ROW_10}`, () => {
  it('claimed and failed three times, the first two requeue and the third returns dead with reason max_attempts', async () => {
    expect(KIND_SPECS.subscription_check.maxAttempts).toBe(3);
    const id = await enqueueJob('subscription_check');
    const outcomes: DeadOutcome[] = [];
    const statuses: string[] = [];

    for (const attempts of [1, 2, 3]) {
      const job = await claimAndActivateJob(id);
      expect(job.attempts).toBe(attempts);
      outcomes.push(await committed(failNow(leaseOf(job), `Error: attempt ${String(attempts)}`)));
      statuses.push((await jobRow(id)).status);
      // Past any per-kind backoff, so the next claim finds the job due.
      clock.advance(HOUR_MS);
    }

    expect(outcomes.map((o) => o.dead?.reason)).toEqual([undefined, undefined, 'max_attempts']);
    expect(statuses).toEqual(['queued', 'queued', 'dead']);
    expect(await jobRow(id)).toMatchObject({
      status: 'dead',
      attempts: 3,
      last_error: 'Error: attempt 3',
    });
  });
});

describe(`${ADR_0001_FENCING}`, () => {
  const STALE_OPS: Array<{
    op: string;
    run: (
      tx: Tx,
      lease: JobLease,
      post: PostCommit,
    ) => Promise<{ result: FencedResult; dead?: unknown }>;
  }> = [
    { op: 'complete', run: async (tx, l) => ({ result: await complete(tx, l, clock.now()) }) },
    { op: 'fail', run: (tx, l, post) => failNow(l, 'Error: stale')(tx, post) },
    {
      op: 'fail with runAt',
      run: (tx, l, post) => failNow(l, 'Error: stale', at(clock.now(), MINUTE_MS))(tx, post),
    },
    {
      op: 'reschedule',
      run: async (tx, l) => ({ result: await reschedule(tx, l, at(clock.now(), MINUTE_MS)) }),
    },
    { op: 'release', run: (tx, l, post) => releaseNow(l)(tx, post) },
  ];

  it.each(STALE_OPS)(
    'a stale token makes $op return lease_lost and change nothing',
    async ({ run }) => {
      const { id, stale } = await staleAndCurrent('process_inbox');
      const before = await jobRow(id);

      const out = await committed((tx, post) => run(tx, stale, post));

      expect(out.result).toBe('lease_lost');
      expect(out.dead).toBeUndefined();
      expect(await jobRow(id)).toStrictEqual(before);
    },
  );

  it('a stale fail on a job at max_attempts marks nothing dead, runs no hook and counts nothing', async () => {
    const max = KIND_SPECS.subscription_check.maxAttempts;
    const id = await enqueueJob('subscription_check');
    // Two below the budget, so the reclaim brings attempts to max without claim killing it.
    await setAttempts(id, max - 2);
    const first = await claimAndActivateJob(id);
    clock.advance(LEASE_MS + 1);
    const second = await claimAndActivateJob(id);
    expect(second.attempts).toBe(max);
    const before = await deadCount('subscription_check', 'max_attempts');

    const stale = await committed(failNow(leaseOf(first), 'Error: stale'));

    expect(stale.result).toBe('lease_lost');
    expect(stale.dead).toBeUndefined();
    expect(hookCalls).toEqual([]);
    expect(await deadCount('subscription_check', 'max_attempts')).toBe(before);
    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      lease_token: second.leaseToken,
      last_error: null,
    });

    const current = await committed(failNow(leaseOf(second), 'Error: current'));

    expect(required(current.dead, 'the current holder dead info').reason).toBe('max_attempts');
  });

  const FINISHED: Array<{
    status: 'done' | 'dead';
    priorAttempts: number;
    finish: (lease: JobLease) => Promise<unknown>;
  }> = [
    {
      status: 'done',
      priorAttempts: 0,
      finish: (l) => committed((tx) => complete(tx, l, clock.now())),
    },
    {
      status: 'dead',
      priorAttempts: KIND_SPECS.process_inbox.maxAttempts - 1,
      finish: (l) => committed(failNow(l, 'Error: last')),
    },
  ];

  it.each(FINISHED)(
    'a $status row carrying the matching lease_token still makes every fenced op return lease_lost and a heartbeat false',
    async ({ status, priorAttempts, finish }) => {
      const id = await enqueueJob('process_inbox');
      await setAttempts(id, priorAttempts);
      const lease = leaseOf(await claimAndActivateJob(id));
      await finish(lease);
      // Puts the job's own token back on the finished row, so only the status fence can stop a write.
      await tdb.sql
        .updateTable('jobs')
        .set({ lease_token: lease.leaseToken, lease_until: at(clock.now(), LEASE_MS) })
        .where('id', '=', id)
        .execute();
      const before = await jobRow(id);
      expect(before).toMatchObject({ status, lease_token: lease.leaseToken });
      clock.advance(MINUTE_MS);

      for (const { op, run } of STALE_OPS) {
        const out = await committed((tx, post) => run(tx, lease, post));
        expect({ op, ...out }).toStrictEqual({ op, result: 'lease_lost' });
        expect(await jobRow(id)).toStrictEqual(before);
      }
      expect(await inTx((tx) => heartbeat(tx, lease, { clock, leaseMs: LEASE_MS }))).toBe(false);
      expect(await jobRow(id)).toStrictEqual(before);
    },
  );

  it('once complete clears the token, a second complete with it returns lease_lost', async () => {
    const id = await enqueueJob('process_inbox');
    const job = await claimAndActivateJob(id);
    expect(await committed((tx) => complete(tx, leaseOf(job), clock.now()))).toBe('ok');
    const done = await jobRow(id);
    clock.advance(MINUTE_MS);

    expect(await committed((tx) => complete(tx, leaseOf(job), clock.now()))).toBe('lease_lost');
    expect(await jobRow(id)).toStrictEqual(done);
  });
});

describe(`${ADR_0001_HEARTBEAT}`, () => {
  it('a heartbeat with the current token moves lease_until to now + leaseMs and returns true', async () => {
    const id = await enqueueJob('process_inbox');
    const job = await claimAndActivateJob(id);
    clock.advance(20_000);
    const beatAt = clock.now();

    const ok = await inTx((tx) => heartbeat(tx, leaseOf(job), { clock, leaseMs: 90_000 }));

    expect(ok).toBe(true);
    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      attempts: 1,
      lease_token: job.leaseToken,
      lease_until: at(beatAt, 90_000),
    });
  });

  it('a heartbeat with an earlier now leaves lease_until unchanged and returns true', async () => {
    const id = await enqueueJob('process_inbox');
    const job = await claimAndActivateJob(id);
    clock.advance(20_000);
    expect(await inTx((tx) => heartbeat(tx, leaseOf(job), { clock, leaseMs: LEASE_MS }))).toBe(
      true,
    );
    const after = await jobRow(id);
    expect(after.lease_until).toEqual(at(T0, 20_000 + LEASE_MS));

    // Overlapping beats can commit out of order; an older one must not shorten the lease.
    clock.set(at(T0, 10_000));
    expect(await inTx((tx) => heartbeat(tx, leaseOf(job), { clock, leaseMs: LEASE_MS }))).toBe(
      true,
    );
    expect(await jobRow(id)).toStrictEqual(after);
  });

  it('a heartbeat with a stale token returns false and leaves the row alone', async () => {
    const { id, stale } = await staleAndCurrent('process_inbox');
    const before = await jobRow(id);

    const ok = await inTx((tx) => heartbeat(tx, stale, { clock, leaseMs: LEASE_MS }));

    expect(ok).toBe(false);
    expect(await jobRow(id)).toStrictEqual(before);
  });

  it('a heartbeat after the job completed returns false', async () => {
    const id = await enqueueJob('process_inbox');
    const job = await claimAndActivateJob(id);
    await committed((tx) => complete(tx, leaseOf(job), clock.now()));
    const done = await jobRow(id);

    const ok = await inTx((tx) => heartbeat(tx, leaseOf(job), { clock, leaseMs: LEASE_MS }));

    expect(ok).toBe(false);
    expect(await jobRow(id)).toStrictEqual(done);
  });

  const INVALID_BEATS: Array<{ what: string; now: Date; leaseMs: number }> = [
    { what: 'an invalid now', now: INVALID_DATE, leaseMs: LEASE_MS },
    { what: 'leaseMs 0', now: T0, leaseMs: 0 },
    { what: 'a negative leaseMs', now: T0, leaseMs: -1 },
    { what: 'a NaN leaseMs', now: T0, leaseMs: Number.NaN },
  ];

  it.each(INVALID_BEATS)(
    'rejects $what with a RangeError and leaves lease_until alone',
    async ({ now, leaseMs }) => {
      const id = await enqueueJob('process_inbox');
      const job = await claimAndActivateJob(id);
      const before = await jobRow(id);

      // The wrapper turns a synchronous throw into a rejection, so either validation style passes.
      await expect(
        inTx((tx) => heartbeat(tx, leaseOf(job), { clock: { now: () => now }, leaseMs })),
      ).rejects.toThrow(RangeError);
      expect(await jobRow(id)).toStrictEqual(before);
    },
  );
});

describe(`${ADR_0001_UNKNOWN}`, () => {
  it('the first release sets first_released_at, gives the attempt back and reschedules now + 5 min', async () => {
    const id = await enqueueJob('process_inbox');
    const job = await claimAndActivateJob(id);
    expect(job.attempts).toBe(1);

    const out = await committed(releaseNow(leaseOf(job)));

    expect(out.result).toBe('ok');
    expect(out.dead).toBeUndefined();
    expect(await jobRow(id)).toMatchObject({
      status: 'queued',
      attempts: 0,
      run_at: at(T0, RELEASE_DELAY_MS),
      first_released_at: T0,
      lease_token: null,
      lease_until: null,
      finished_at: null,
    });
  });

  it('a second release keeps first_released_at and reschedules from the new now', async () => {
    const id = await enqueueJob('process_inbox');
    await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));
    clock.advance(RELEASE_DELAY_MS);
    const secondAt = clock.now();

    const out = await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));

    expect(out.dead).toBeUndefined();
    expect(await jobRow(id)).toMatchObject({
      status: 'queued',
      attempts: 0,
      run_at: at(secondAt, RELEASE_DELAY_MS),
      first_released_at: T0,
    });
  });

  it('first_released_at exactly 24 h old is released again, not dead', async () => {
    const id = await enqueueJob('process_inbox');
    await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));
    clock.set(at(T0, DAY_MS));

    const out = await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));

    expect(out.result).toBe('ok');
    expect(out.dead).toBeUndefined();
    expect(await jobRow(id)).toMatchObject({
      status: 'queued',
      first_released_at: T0,
      run_at: at(T0, DAY_MS + RELEASE_DELAY_MS),
    });
  });

  it('first_released_at older than 24 h goes dead with unknown_payload_v and shows in listDead', async () => {
    const id = await enqueueJob('process_inbox');
    await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));
    clock.set(at(T0, DAY_MS + 1));
    const deadAt = clock.now();
    const job = await claimAndActivateJob(id);
    const before = await deadCount('process_inbox', UNKNOWN_PAYLOAD_V);

    const out = await committed(releaseNow(leaseOf(job)));

    expect(out.result).toBe('ok');
    expect(required(out.dead, 'the dead info')).toMatchObject({
      id,
      kind: 'process_inbox',
      reason: UNKNOWN_PAYLOAD_V,
      lastError: UNKNOWN_PAYLOAD_V,
      dedupeKey: job.dedupeKey,
    });
    expect(await jobRow(id)).toMatchObject({
      status: 'dead',
      last_error: UNKNOWN_PAYLOAD_V,
      finished_at: deadAt,
      lease_token: null,
      lease_until: null,
    });
    expect(await deadCount('process_inbox', UNKNOWN_PAYLOAD_V)).toBe(before + 1);
    const listed = await inTx((tx) => listDead(tx, ACCT_A, { limit: 10 }));
    expect(listed).toEqual([
      expect.objectContaining({ id, kind: 'process_inbox', lastError: UNKNOWN_PAYLOAD_V }),
    ]);
  });

  it('complete clears first_released_at and finishes the job', async () => {
    const id = await enqueueJob('process_inbox');
    await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));
    clock.advance(RELEASE_DELAY_MS);
    const job = await claimAndActivateJob(id);
    expect(job.firstReleasedAt).toEqual(T0);
    const doneAt = clock.now();

    expect(await committed((tx) => complete(tx, leaseOf(job), doneAt))).toBe('ok');

    expect(await jobRow(id)).toMatchObject({
      status: 'done',
      first_released_at: null,
      finished_at: doneAt,
      lease_token: null,
      lease_until: null,
      attempts: 1,
    });
  });
});

describe(`${ADR_0008_POST_COMMIT}`, () => {
  it('fail to dead in a transaction the caller rolls back counts nothing and leaves the job running; the committed retry counts once', async () => {
    const max = KIND_SPECS.subscription_check.maxAttempts;
    const id = await enqueueJob('subscription_check');
    await setAttempts(id, max - 1);
    const job = await claimAndActivateJob(id);
    const before = await deadCount('subscription_check', 'max_attempts');

    const undone = await rolledBack(failNow(leaseOf(job), 'Error: rolled back'));

    expect(required(undone.dead, 'the dead info inside the rolled-back transaction').reason).toBe(
      'max_attempts',
    );
    expect(await deadCount('subscription_check', 'max_attempts')).toBe(before);
    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      lease_token: job.leaseToken,
      last_error: null,
    });

    const countsInTx: number[] = [];
    await committed(async (tx, post) => {
      const out = await failNow(leaseOf(job), 'Error: committed')(tx, post);
      countsInTx.push(await deadCount('subscription_check', 'max_attempts'));
      return out;
    });

    expect(countsInTx).toEqual([before]);
    expect(await deadCount('subscription_check', 'max_attempts')).toBe(before + 1);
    expect((await jobRow(id)).status).toBe('dead');
  });

  it('release past 24 h in a transaction the caller rolls back counts nothing; the committed retry counts once', async () => {
    const id = await enqueueJob('process_inbox');
    await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));
    clock.set(at(T0, DAY_MS + MINUTE_MS));
    const job = await claimAndActivateJob(id);
    const before = await deadCount('process_inbox', UNKNOWN_PAYLOAD_V);

    const undone = await rolledBack(releaseNow(leaseOf(job)));

    expect(required(undone.dead, 'the dead info inside the rolled-back transaction').reason).toBe(
      UNKNOWN_PAYLOAD_V,
    );
    expect(await deadCount('process_inbox', UNKNOWN_PAYLOAD_V)).toBe(before);
    expect(await jobRow(id)).toMatchObject({ status: 'running', lease_token: job.leaseToken });

    await committed(releaseNow(leaseOf(job)));

    expect(await deadCount('process_inbox', UNKNOWN_PAYLOAD_V)).toBe(before + 1);
    expect((await jobRow(id)).status).toBe('dead');
  });
});

describe(`${ADR_0001_SEND_DEAD}`, () => {
  const NO_HOOK = /no onDead hook registered for send kind send_retry_prompt/;

  it('fail at max_attempts for a send kind with no hook rejects; the job stays running, the transaction stays usable and nothing is counted', async () => {
    const max = KIND_SPECS.send_retry_prompt.maxAttempts;
    const id = await enqueueJob('send_retry_prompt', { waitId: 'w-1' });
    await setAttempts(id, max - 1);
    const job = await claimAndActivateJob(id);
    expect(job.attempts).toBe(max);
    const before = await deadCount('send_retry_prompt', 'max_attempts');

    const statusInTx = await committed(async (tx, post) => {
      await expect(failNow(leaseOf(job), 'Error: send failed')(tx, post)).rejects.toThrow(NO_HOOK);
      // The same transaction still answers queries after the rejected dead mark.
      const row = await sqlOf(tx)
        .selectFrom('jobs')
        .select('status')
        .where('id', '=', id)
        .executeTakeFirstOrThrow();
      return row.status;
    });

    expect(statusInTx).toBe('running');
    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      attempts: max,
      lease_token: job.leaseToken,
      last_error: null,
      finished_at: null,
    });
    expect(await deadCount('send_retry_prompt', 'max_attempts')).toBe(before);
  });

  it('release past 24 h for a send kind with no hook rejects the same way and the job stays running', async () => {
    const id = await enqueueJob('send_retry_prompt', { waitId: 'w-1' });
    await committed(releaseNow(leaseOf(await claimAndActivateJob(id))));
    clock.set(at(T0, DAY_MS + MINUTE_MS));
    const job = await claimAndActivateJob(id);
    const before = await deadCount('send_retry_prompt', UNKNOWN_PAYLOAD_V);

    await committed(async (tx, post) => {
      await expect(releaseNow(leaseOf(job))(tx, post)).rejects.toThrow(NO_HOOK);
    });

    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      lease_token: job.leaseToken,
      first_released_at: T0,
    });
    expect(await deadCount('send_retry_prompt', UNKNOWN_PAYLOAD_V)).toBe(before);
  });
});

describe(`${ADR_0001_TIME}`, () => {
  const INVALID_INPUTS: Array<{
    op: string;
    run: (tx: Tx, lease: JobLease, post: PostCommit) => Promise<unknown>;
  }> = [
    { op: 'complete with an invalid now', run: (tx, l) => complete(tx, l, INVALID_DATE) },
    {
      op: 'fail with an invalid now',
      run: (tx, l, post) =>
        fail(tx, l, { message: 'Error: x' }, { hooks: testDeadHooks, now: INVALID_DATE, post }),
    },
    {
      op: 'fail with an invalid runAt',
      run: (tx, l, post) =>
        fail(
          tx,
          l,
          { message: 'Error: x' },
          { hooks: testDeadHooks, now: clock.now(), runAt: INVALID_DATE, post },
        ),
    },
    { op: 'reschedule with an invalid runAt', run: (tx, l) => reschedule(tx, l, INVALID_DATE) },
    {
      op: 'release with an invalid now',
      run: (tx, l, post) => release(tx, l, { hooks: testDeadHooks, now: INVALID_DATE, post }),
    },
  ];

  it.each(INVALID_INPUTS)(
    'rejects $op with a RangeError and leaves the job running',
    async ({ run }) => {
      const id = await enqueueJob('process_inbox');
      const job = await claimAndActivateJob(id);
      const before = await jobRow(id);

      await expect(committed((tx, post) => run(tx, leaseOf(job), post))).rejects.toThrow(
        RangeError,
      );
      expect(await jobRow(id)).toStrictEqual(before);
    },
  );
});
