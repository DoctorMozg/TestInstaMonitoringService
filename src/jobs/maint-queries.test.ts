import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pg from 'pg';
import pino from 'pino';
import { PostCommit } from '#shared/post-commit';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import {
  markAbuse,
  markReauthRequired,
  offboard,
  pauseAccountUntil,
  pauseAppUntil,
  upsertAccountOnPublish,
} from '#db/accounts';
import { createDb, destroyDb, sqlOf, withTx, type Db, type Tx } from '#db/connection';
import { createAutomation } from '#db/automations';
import { KIND_SPECS, type JobKind } from './kinds.ts';
import type { ClaimedJob, QueueHealth, SubscriptionHealthEntry } from './port.ts';
import { enqueue } from './enqueue.ts';
import { claim } from './claim.ts';
import { listDead, markDead, retryDead } from './dead.ts';
import { complete } from './results.ts';
import { purge } from './purge.ts';
import { queueHealth, subscriptionHealth } from './health.ts';

const ROW_13_PURGE =
  'ADR-0008 row 13: "`listDead` excludes `subscription_check`; its dead rows are purged at 7 days"';
const ROW_21_FINISHED_AT =
  'ADR-0008 row 21: "ADR-0001\'s 7-day purges of `done` jobs and of `dead` `subscription_check` jobs count from it"';
const PURGE_LIMIT =
  'ADR-0001: "`purge(trx, now, limit)` deletes up to `limit` `done` jobs, and `dead` `subscription_check` jobs, whose `finished_at < now - 7 days`"';
const ROW_20_ACTIVE_ONLY =
  'ADR-0008 row 20: "Only accounts with `send_state = \'active\'` are checked and reported" and `subscriptionHealth` "returns `max(finished_at)` of the account\'s `done` `subscription_check` jobs, or 0 when the retained rows hold none"';
const ROW_13_GAUGE =
  'ADR-0008 row 13: "`listDead` omits an account\'s `subscription_check` jobs while its gauge reads their `finished_at`"';
const ROW_7_INDEX =
  "ADR-0008 row 7: \"`jobs (account_id, finished_at) WHERE kind = 'subscription_check' AND status = 'done'` serves row 20's gauge\"";
const OBSERVABILITY =
  'ADR-0001: "`queueHealth` returns the oldest queued age per priority, the paused backlog and the age of the oldest `running` job"';
const CLAIM_PREDICATE =
  'ADR-0001: "The queued age counts claimable rows only (the claim predicate), and the paused backlog is a separate count."';
const PAUSE_EXPIRY =
  'ADR-0001: "skips send kinds whose account has `sends_paused_until > now` or `send_state` is `paused_abuse` or `reauth_required`"';
const ROW_20_APP_PAUSE =
  "ADR-0008 row 20: \"`subscription_check` is skipped by ADR-0001's claim while the `'*'` row is paused\"";
const ROW_9_ZERO =
  'ADR-0008 row 9: "Queue ages (`jobs_oldest_queued_seconds`, `jobs_oldest_running_seconds`) stay ages, 0 when no row qualifies"';
const DRAIN_GAUGE =
  'ADR-0008 metric map: "`pr_backlog_drain_seconds{account_id}` gauge (queued private-reply jobs / refill rate)"';
const RETRY_DEAD_SAME_ROW =
  'ADR-0001: "`retryDead` resets the same row to `queued`, `attempts = 0`, and clears `first_released_at`, `last_error` and `finished_at`, so the unique key never blocks a retry"';

const T0 = new Date('2026-03-01T12:00:00.000Z');
const SECOND_MS = 1_000;
const DAY_MS = 86_400_000;
const PURGE_AGE_MS = 7 * DAY_MS;
const LEASE_MS = 30_000;
// Long enough that the running fixture jobs still hold their lease at T0, so claim does not reclaim them.
const RUNNING_LEASE_MS = 2 * 3_600_000;
const PAUSE_END = new Date(T0.getTime() + 3_600_000);
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const BUCKETS = { prCapacity: 10, prRefillPerHour: 10, sendCapacity: 10, sendRefillPerSecond: 1 };

const ACTIVE = 'acct-active';
const PAUSED = 'acct-paused';
const ABUSE = 'acct-abuse';
const REAUTH = 'acct-reauth';
const OFFBOARDED = 'acct-offboarded';
const NO_ROW = 'acct-no-row';
const APP = '*';

const log = pino({ level: 'silent' });

const BODIES: Record<JobKind, (accountId: string | null) => unknown> = {
  process_inbox: () => ({ inboxEventId: randomUUID() }),
  wait_timeout: () => ({ waitId: randomUUID() }),
  reroute_unmatched: () => ({ waitId: randomUUID(), aliasId: randomUUID() }),
  execute_step: () => ({ runId: randomUUID(), cursorSeq: 0 }),
  send_prompt: () => ({ waitId: randomUUID() }),
  send_retry_prompt: () => ({ waitId: randomUUID(), invalidCount: 1 }),
  cancel_runs: () => ({
    automationVersionId: randomUUID(),
    requestId: randomUUID(),
    requestedAt: '2026-01-01T00:00:00.000Z',
  }),
  subscription_check: (accountId) => ({ accountId: required(accountId, 'an account id') }),
  retention_sweep: () => ({ day: '2026-01-01' }),
};

let t: TestDatabase;

beforeAll(async () => {
  t = await startTestDatabase();
});

afterAll(async () => {
  // t is unassigned when beforeAll failed.
  await (t as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await t.reset();
  await inTx(async (tx) => {
    for (const accountId of [ACTIVE, PAUSED, ABUSE, REAUTH, OFFBOARDED]) {
      await upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId,
        now: ago(90 * 86_400),
        buckets: BUCKETS,
      });
    }
    await pauseAccountUntil(tx, { accountId: PAUSED, until: PAUSE_END, reason: 'test' });
    const gated = [
      await markAbuse(tx, { accountId: ABUSE, reason: 'test' }),
      await markReauthRequired(tx, { accountId: REAUTH, reason: 'test' }),
      (await offboard(tx, { accountId: OFFBOARDED })) !== null,
    ];
    if (gated.includes(false)) throw new Error(`account state setup failed: ${String(gated)}`);
  });
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(t.db, fn);
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined) {
    throw new Error(`expected ${what}, got ${String(value)}`);
  }
  return value;
}

// Negative seconds are in the future of T0.
function ago(seconds: number, from: Date = T0): Date {
  return new Date(from.getTime() - seconds * SECOND_MS);
}

// Code-unit order, like toSorted() without a comparator, so the order never depends on the locale.
function compareCodeUnits(a: string, b: string): number {
  if (a < b) return -1;
  return a > b ? 1 : 0;
}

function sorted(values: readonly string[]): string[] {
  return values.toSorted(compareCodeUnits);
}

async function enqueueJob(
  kind: JobKind,
  accountId: string | null,
  at: { runAt: Date; createdAt?: Date },
): Promise<string> {
  const result = await inTx(async (tx) => {
    const body = BODIES[kind](accountId);
    if (kind === 'cancel_runs') {
      const cancel = body as { automationVersionId: string };
      await createAutomation(tx, {
        id: randomUUID(),
        versionId: cancel.automationVersionId,
        accountId: 'fixture',
        name: 'fixture',
        definition: {},
        now: T0,
      });
    }
    return enqueue(tx, {
      kind,
      body,
      dedupeKey: `test-${randomUUID()}`,
      accountId,
      runAt: at.runAt,
      now: at.createdAt ?? at.runAt,
      envelope: accountId === null ? {} : { accountId },
    });
  });
  if (result.status !== 'enqueued') throw new Error(`fixture ${kind} was not enqueued`);
  return result.id;
}

function claimAt(
  now: Date,
  opts: { limit?: number; leaseMs?: number } = {},
): Promise<ClaimedJob[]> {
  return claim(t.db, {
    hooks: testDeadHooks,
    now,
    limit: opts.limit ?? 100,
    leaseMs: opts.leaseMs ?? LEASE_MS,
    log,
  });
}

// finished_at is what markDead writes. The fixture claim takes the oldest due job, so create dead
// rows before any other due queued row (the id check below catches a wrong pick).
async function deadJob(
  kind: JobKind,
  accountId: string | null,
  finishedAt: Date,
  createdAt: Date = ago(3_600, finishedAt),
): Promise<string> {
  const id = await enqueueJob(kind, accountId, { runAt: ago(60, finishedAt), createdAt });
  const got = await claimAt(finishedAt, { limit: 1 });
  const job = required(got[0], `the claim of ${kind} ${id}`);
  if (job.id !== id) throw new Error(`fixture claim took ${job.id}, not ${id}`);
  const outcome = await inTx((tx) =>
    markDead(
      tx,
      { id, leaseToken: job.leaseToken },
      {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'test failure',
        now: finishedAt,
      },
    ),
  );
  if (outcome.result !== 'ok') throw new Error(`fixture markDead lost the lease of ${id}`);
  return id;
}

async function finishThroughSql(id: string, status: 'dead', finishedAt: Date): Promise<void> {
  const result = await t.sql
    .updateTable('jobs')
    .set({
      status,
      attempts: 1,
      finished_at: finishedAt,
      last_error: 'test failure',
    })
    .where('id', '=', id)
    .executeTakeFirst();
  if (result.numUpdatedRows !== 1n) {
    throw new Error(`fixture ${status} update of ${id} hit ${String(result.numUpdatedRows)} rows`);
  }
}

// Like deadJob, the fixture claim takes the oldest due job, so call this while no other job is due at createdAt.
async function doneJob(
  kind: JobKind,
  accountId: string | null,
  at: { createdAt: Date; finishedAt: Date },
): Promise<string> {
  const id = await enqueueJob(kind, accountId, { runAt: at.createdAt, createdAt: at.createdAt });
  const got = await claimAt(at.createdAt, { limit: 1 });
  const job = required(got[0], `the claim of ${kind} ${id}`);
  if (job.id !== id) throw new Error(`fixture claim took ${job.id}, not ${id}`);
  const result = await inTx((tx) =>
    complete(tx, { id, leaseToken: job.leaseToken }, at.finishedAt),
  );
  if (result !== 'ok') throw new Error(`fixture complete lost the lease of ${id}`);
  return id;
}

async function jobIds(): Promise<string[]> {
  const rows = await t.sql.selectFrom('jobs').select('id').execute();
  return sorted(rows.map((r) => r.id));
}

async function deadListed(accountId: string): Promise<string[]> {
  const views = await inTx((tx) => listDead(tx, accountId, { limit: 50 }));
  return sorted(views.map((v) => v.id));
}

function healthEntries(): Promise<SubscriptionHealthEntry[]> {
  return inTx((tx) => subscriptionHealth(tx));
}

function purgeAt(now: Date, limit = 100): Promise<number> {
  return inTx((tx) => purge(tx, { now, limit }));
}

async function backendPid(tx: Tx): Promise<number> {
  const { rows } = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
  return required(rows[0], 'a backend pid row').pid;
}

type Started<T> = { pid: Promise<number>; done: Promise<T>; isSettled(): boolean };

// A failure before the pid is known rejects `pid` too, so a test awaiting it fails fast instead of hanging.
function startTx<T>(work: (tx: Tx) => Promise<T>): Started<T> {
  const pid = Promise.withResolvers<number>();
  // The same error also rejects `done`, so an unobserved `pid` must not add an unhandled rejection.
  void pid.promise.catch(() => undefined);
  let settled = false;
  const done = withTx(t.db, async (tx) => {
    pid.resolve(await backendPid(tx));
    return work(tx);
  });
  void done.then(
    () => {
      settled = true;
    },
    (err: unknown) => {
      settled = true;
      pid.reject(err);
    },
  );
  return { pid: pid.promise, done, isSettled: () => settled };
}

// Reports whether the transaction is waiting on a lock or finished without waiting.
async function blockedOrSettled(started: Started<unknown>): Promise<'blocked' | 'settled'> {
  const pid = await started.pid;
  const signal = AbortSignal.timeout(BLOCK_DEADLINE_MS);
  for (;;) {
    if (started.isSettled()) {
      // Surfaces the tx's real error before reporting it settled.
      await started.done;
      return 'settled';
    }
    const { rows } = await sql<{
      pids: number[];
    }>`SELECT pg_blocking_pids(${pid}) AS pids`.execute(t.sql);
    if ((rows[0]?.pids ?? []).length > 0) return 'blocked';
    if (signal.aborted) {
      throw new Error(
        `backend ${String(pid)} neither blocked nor settled within ${String(BLOCK_DEADLINE_MS)} ms`,
      );
    }
    await delay(POLL_INTERVAL_MS);
  }
}

describe(`${ROW_13_PURGE}`, () => {
  it('a dead subscription_check finished over 7 days ago is purged, a dead process_inbox of any age stays, and listDead never listed the subscription_check', async () => {
    const oldCheck = await deadJob('subscription_check', ACTIVE, ago(8 * 86_400));
    const recentCheck = await deadJob('subscription_check', ACTIVE, ago(6 * 86_400));
    const oldInbox = await deadJob('process_inbox', ACTIVE, ago(365 * 86_400));

    expect(await jobIds()).toEqual(sorted([oldCheck, recentCheck, oldInbox]));
    expect(await deadListed(ACTIVE)).toEqual([oldInbox]);

    expect(await purgeAt(T0)).toBe(1);

    expect(await jobIds()).toEqual(sorted([recentCheck, oldInbox]));
    expect(await deadListed(ACTIVE)).toEqual([oldInbox]);
  });

  it('dead jobs of every kind but subscription_check, send kinds included, survive the purge, however old', async () => {
    const longAgo = ago(400 * 86_400);
    const kept: string[] = [];
    for (const kind of [
      'process_inbox',
      'wait_timeout',
      'reroute_unmatched',
      'cancel_runs',
      'retention_sweep',
    ] as const) {
      kept.push(await deadJob(kind, null, longAgo));
    }
    // markDead of a send kind needs an onDead hook in a process-global registry, so these go dead through t.sql.
    for (const kind of ['execute_step', 'send_prompt', 'send_retry_prompt'] as const) {
      const id = await enqueueJob(kind, ACTIVE, { runAt: ago(60, longAgo) });
      await finishThroughSql(id, 'dead', longAgo);
      kept.push(id);
    }

    expect(await purgeAt(T0)).toBe(0);
    expect(await jobIds()).toEqual(sorted(kept));
  });
});

describe(`${ROW_21_FINISHED_AT}`, () => {
  it('a done job created 30 days ago but finished 6 days ago stays, while one finished just over 7 days ago is purged', async () => {
    const createdLongAgo = ago(30 * 86_400);
    const finishedRecently = await doneJob('process_inbox', null, {
      createdAt: createdLongAgo,
      finishedAt: ago(6 * 86_400),
    });
    await doneJob('wait_timeout', null, {
      createdAt: createdLongAgo,
      finishedAt: new Date(T0.getTime() - PURGE_AGE_MS - 1),
    });

    expect(await purgeAt(T0)).toBe(1);

    expect(await jobIds()).toEqual([finishedRecently]);
  });

  it('a dead subscription_check created 30 days ago but finished 6 days ago stays, as does one finished exactly 7 days before now, while one finished 1 ms earlier is purged', async () => {
    const createdLongAgo = ago(30 * 86_400);
    await deadJob(
      'subscription_check',
      ACTIVE,
      new Date(T0.getTime() - PURGE_AGE_MS - 1),
      createdLongAgo,
    );
    const atBoundary = await deadJob(
      'subscription_check',
      ACTIVE,
      new Date(T0.getTime() - PURGE_AGE_MS),
      createdLongAgo,
    );
    const finishedRecently = await deadJob(
      'subscription_check',
      ACTIVE,
      ago(6 * 86_400),
      createdLongAgo,
    );

    expect(await purgeAt(T0)).toBe(1);

    expect(await jobIds()).toEqual(sorted([atBoundary, finishedRecently]));
  });

  it('a done job finished exactly 7 days before now stays (finished_at < now - 7 days is strict) and goes once the clock is 1 ms later', async () => {
    const clock = new FakeClock(T0);
    const id = await doneJob('send_prompt', ACTIVE, {
      createdAt: ago(10 * 86_400),
      finishedAt: new Date(T0.getTime() - PURGE_AGE_MS),
    });

    expect(await purgeAt(clock.now())).toBe(0);
    expect(await jobIds()).toEqual([id]);

    clock.advance(1);
    expect(await purgeAt(clock.now())).toBe(1);
    expect(await jobIds()).toEqual([]);
  });

  it('queued and running jobs are never purged, however old their created_at and run_at', async () => {
    const longAgo = ago(60 * 86_400);
    const running = await enqueueJob('process_inbox', null, { runAt: longAgo, createdAt: longAgo });
    const got = await claimAt(longAgo, { limit: 1 });
    expect(got.map((j) => j.id)).toEqual([running]);
    const queued = await enqueueJob('subscription_check', ACTIVE, {
      runAt: longAgo,
      createdAt: longAgo,
    });

    expect(await purgeAt(T0)).toBe(0);
    expect(await jobIds()).toEqual(sorted([running, queued]));
  });
});

describe(`${PURGE_LIMIT}`, () => {
  it('touches at most limit rows per call and returns the number deleted, so repeated calls drain the eligible rows to 0', async () => {
    const old = ago(10 * 86_400);
    const eligible = [
      await deadJob('subscription_check', ACTIVE, old),
      await deadJob('subscription_check', PAUSED, ago(20 * 86_400)),
      await doneJob('process_inbox', null, { createdAt: old, finishedAt: old }),
      await doneJob('subscription_check', ACTIVE, { createdAt: old, finishedAt: old }),
      await doneJob('execute_step', ACTIVE, { createdAt: old, finishedAt: old }),
    ];
    const kept = [
      await deadJob('process_inbox', ACTIVE, old),
      await doneJob('process_inbox', null, { createdAt: old, finishedAt: ago(86_400) }),
    ];
    expect(eligible).toHaveLength(5);

    expect(await purgeAt(T0, 2)).toBe(2);
    expect(await jobIds()).toHaveLength(5);
    expect(await purgeAt(T0, 2)).toBe(2);
    expect(await purgeAt(T0, 2)).toBe(1);
    expect(await purgeAt(T0, 2)).toBe(0);

    expect(await jobIds()).toEqual(sorted(kept));
  });

  it.each([0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY])(
    'rejects limit %s with a RangeError and deletes nothing',
    async (limit) => {
      const old = ago(10 * 86_400);
      const id = await doneJob('process_inbox', null, { createdAt: old, finishedAt: old });

      await expect(purgeAt(T0, limit)).rejects.toThrow(RangeError);
      expect(await jobIds()).toEqual([id]);
    },
  );

  it('rejects an invalid now with a RangeError', async () => {
    await expect(purgeAt(new Date('not a date'))).rejects.toThrow(RangeError);
  });
});

describe(`${RETRY_DEAD_SAME_ROW}`, () => {
  it('a purge running while retryDead revives an old dead subscription_check leaves the revived row queued and still deletes the other eligible rows', async () => {
    const revived = await deadJob('subscription_check', ACTIVE, ago(10 * 86_400));
    await deadJob('subscription_check', PAUSED, ago(9 * 86_400));
    await doneJob('process_inbox', null, {
      createdAt: ago(11 * 86_400),
      finishedAt: ago(10 * 86_400),
    });
    // Never purgeable, so it pins that the purge still tells eligible rows from the rest.
    const keptInbox = await deadJob('process_inbox', ACTIVE, ago(10 * 86_400));

    const retried = Promise.withResolvers<Awaited<ReturnType<typeof retryDead>>>();
    const gate = Promise.withResolvers<undefined>();
    const a = startTx(async (tx) => {
      const outcome = await retryDead(tx, { id: revived, accountId: null, now: T0 });
      retried.resolve(outcome);
      await gate.promise;
      return outcome;
    });
    // A failure in A before its retry must fail the test instead of leaving `retried` pending.
    void a.done.catch((err: unknown) => {
      retried.reject(err);
    });
    let b: Started<number> | undefined;
    try {
      expect(await retried.promise).toBe('retried');
      b = startTx((tx) => purge(tx, { now: T0, limit: 100 }));
      // Observed before polling, so a B failure surfaces through blockedOrSettled, not as an unhandled rejection.
      void b.done.catch(() => undefined);

      const observed = await blockedOrSettled(b);
      gate.resolve(undefined);
      await expect(a.done).resolves.toBe('retried');
      const deleted = await b.done;

      const row = await t.sql
        .selectFrom('jobs')
        .selectAll()
        .where('id', '=', revived)
        .executeTakeFirst();
      expect(row).toMatchObject({ status: 'queued', attempts: 0, finished_at: null, run_at: T0 });
      expect(deleted).toBe(2);
      expect(observed).toBe('settled');
      expect(await jobIds()).toEqual(sorted([revived, keptInbox]));

      expect(await purgeAt(T0)).toBe(0);
      expect(await jobIds()).toEqual(sorted([revived, keptInbox]));
    } finally {
      gate.resolve(undefined);
      await Promise.allSettled([a.done, b?.done]);
    }
  });
});

// port.ts types lastOkAt as Date | null, so the gauge layer maps null to the documented 0.
describe(`${ROW_20_ACTIVE_ONLY}`, () => {
  const NEW = 'acct-new';

  function byAccount(entries: readonly SubscriptionHealthEntry[]): SubscriptionHealthEntry[] {
    return entries.toSorted((a, b) => compareCodeUnits(a.accountId, b.accountId));
  }

  function entriesOf(
    entries: readonly SubscriptionHealthEntry[],
    accountId: string,
  ): SubscriptionHealthEntry[] {
    return entries.filter((e) => e.accountId === accountId);
  }

  // ACTIVE: done checks at 3000, 1000 and 2000 s ago plus later dead, queued and other-kind rows;
  // NEW: only a dead check; PAUSED: one done check; gated, offboarded and '*' accounts: one each.
  async function seededEntries(): Promise<SubscriptionHealthEntry[]> {
    await inTx((tx) =>
      upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: NEW,
        now: ago(3_600),
        buckets: BUCKETS,
      }),
    );
    // Dead rows come first: their fixture claims must find no other due job.
    await deadJob('subscription_check', ACTIVE, ago(500));
    await deadJob('subscription_check', NEW, ago(400));
    for (const finished of [3_000, 1_000, 2_000]) {
      await doneJob('subscription_check', ACTIVE, {
        createdAt: ago(finished + 60),
        finishedAt: ago(finished),
      });
    }
    await doneJob('process_inbox', ACTIVE, { createdAt: ago(200), finishedAt: ago(100) });
    await enqueueJob('subscription_check', ACTIVE, { runAt: ago(-60) });
    // A per-account throttle does not stop the check, so the paused account is still reported.
    await doneJob('subscription_check', PAUSED, { createdAt: ago(1_600), finishedAt: ago(1_500) });
    for (const accountId of [ABUSE, REAUTH, OFFBOARDED, APP]) {
      await doneJob('subscription_check', accountId, { createdAt: ago(900), finishedAt: ago(800) });
    }
    return healthEntries();
  }

  it("reports the latest finished_at of the account's done subscription_check jobs, ignoring its later dead and queued checks and done jobs of other kinds", async () => {
    const entries = await seededEntries();

    expect(entriesOf(entries, ACTIVE)).toEqual([{ accountId: ACTIVE, lastOkAt: ago(1_000) }]);
  });

  it('reports null for an active account whose retained subscription_check jobs hold no done one', async () => {
    const entries = await seededEntries();

    expect(entriesOf(entries, NEW)).toEqual([{ accountId: NEW, lastOkAt: null }]);
  });

  it("omits reauth_required, paused_abuse and offboarded accounts and '*', and still reports an account under a per-account pause", async () => {
    const entries = await seededEntries();

    expect(sorted(entries.map((e) => e.accountId))).toEqual(sorted([ACTIVE, NEW, PAUSED]));
    expect(entriesOf(entries, PAUSED)).toEqual([{ accountId: PAUSED, lastOkAt: ago(1_500) }]);
  });

  it('returns one null entry per active account when no subscription_check has succeeded', async () => {
    const entries = await healthEntries();

    expect(byAccount(entries)).toEqual([
      { accountId: ACTIVE, lastOkAt: null },
      { accountId: PAUSED, lastOkAt: null },
    ]);
  });
});

describe(`${ROW_13_GAUGE}`, () => {
  it('listDead shows only the dead process_inbox while subscriptionHealth reads the done subscription_check finished_at', async () => {
    await deadJob('subscription_check', ACTIVE, ago(300));
    const deadInbox = await deadJob('process_inbox', ACTIVE, ago(200));
    await doneJob('subscription_check', ACTIVE, { createdAt: ago(700), finishedAt: ago(600) });

    expect(await deadListed(ACTIVE)).toEqual([deadInbox]);
    const entries = await healthEntries();
    expect(entries.find((e) => e.accountId === ACTIVE)).toEqual({
      accountId: ACTIVE,
      lastOkAt: ago(600),
    });
  });
});

describe(`${ROW_7_INDEX}`, () => {
  interface Statement {
    text: string;
    values: unknown[];
  }

  interface Capture {
    db: Db;
    statements: Statement[];
    poolErrors: Error[];
  }

  interface Explained {
    entries: SubscriptionHealthEntry[];
    activeAccounts: string[];
    plans: string[];
  }

  // subscriptionHealth's SQL lives in health.ts, so the statements it really sends are recorded
  // from a pool whose clients log query text, then EXPLAINed (without ANALYZE nothing executes).
  function capturingDb(): Capture {
    const statements: Statement[] = [];
    const poolErrors: Error[] = [];
    const pool = new pg.Pool({ connectionString: t.url });
    // Without a listener an idle-client error crashes the worker; collected, it fails the test instead.
    pool.on('error', (err) => {
      poolErrors.push(err);
    });
    pool.on('connect', (client) => {
      const query = client.query.bind(client) as unknown as (
        text: unknown,
        values?: unknown,
      ) => unknown;
      client.query = ((text: unknown, values?: unknown) => {
        if (typeof text === 'string') {
          statements.push({ text, values: Array.isArray(values) ? values : [] });
        }
        return query(text, values);
      }) as unknown as typeof client.query;
    });
    return { db: createDb(pool), statements, poolErrors };
  }

  async function explainWithoutSeqscan(s: Statement): Promise<string> {
    const client = await t.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query('SET LOCAL enable_seqscan = off');
      const { rows } = await client.query<{ 'QUERY PLAN': string }>(`EXPLAIN ${s.text}`, s.values);
      return rows.map((r) => r['QUERY PLAN']).join('\n');
    } finally {
      await client.query('ROLLBACK').then(
        () => {
          client.release();
        },
        (err: unknown) => {
          // Releasing with the error makes the pool discard a client left in an unknown state.
          const failure = err instanceof Error ? err : new Error(String(err));
          client.release(failure);
          throw failure;
        },
      );
    }
  }

  const HEALTH_IDX = 'jobs_subscription_health_idx';
  // A Limit right above a backward scan of the index keyed on the outer account reads one entry per account.
  // Pinning this plan shape is intentional: a per-account LATERAL lookup is required, not just any index use.
  const PER_ACCOUNT_LOOKUP =
    /->\s+Limit\b.*\n\s*->\s+Index (?:Only )?Scan Backward using jobs_subscription_health_idx\b.*\n\s*Index Cond: \(+(?:\w+\.)?account_id = /;

  // 20 more active accounts with 5 done checks each, plus done rows of another kind outside the index.
  async function explainSubscriptionHealth(): Promise<Explained> {
    const bulk = Array.from({ length: 20 }, (_, i) => `acct-bulk-${String(i)}`);
    await inTx(async (tx) => {
      for (const accountId of bulk) {
        await upsertAccountOnPublish(tx, {
          id: randomUUID(),
          accountId,
          now: ago(86_400),
          buckets: BUCKETS,
        });
      }
    });
    await sql`
      INSERT INTO jobs (id, kind, payload, payload_v, account_id, priority, run_at, attempts,
        max_attempts, status, created_at, finished_at)
      SELECT gen_random_uuid(), 'subscription_check',
        jsonb_build_object('envelope', jsonb_build_object('accountId', a.account_id),
          'body', jsonb_build_object('accountId', a.account_id)),
        1, a.account_id, ${KIND_SPECS.subscription_check.priority}::int, ${ago(7_200)}::timestamptz,
        1, ${KIND_SPECS.subscription_check.maxAttempts}::int, 'done', ${ago(7_200)}::timestamptz,
        ${ago(7_200)}::timestamptz + make_interval(secs => g)
      FROM accounts a CROSS JOIN generate_series(1, 5) AS g
      WHERE a.account_id <> ${APP}
    `.execute(t.sql);
    await sql`
      INSERT INTO jobs (id, kind, payload, payload_v, account_id, priority, run_at, attempts,
        max_attempts, status, created_at, finished_at)
      SELECT gen_random_uuid(), 'process_inbox', '{"envelope":{},"body":{}}'::jsonb, 1, NULL,
        ${KIND_SPECS.process_inbox.priority}::int, ${ago(7_200)}::timestamptz, 1,
        ${KIND_SPECS.process_inbox.maxAttempts}::int, 'done', ${ago(7_200)}::timestamptz,
        ${ago(3_600)}::timestamptz
      FROM generate_series(1, 2000)
    `.execute(t.sql);
    await sql`ANALYZE jobs`.execute(t.sql);

    const { db, statements, poolErrors } = capturingDb();
    let entries: SubscriptionHealthEntry[];
    try {
      entries = await withTx(db, (tx) => subscriptionHealth(tx));
    } finally {
      await destroyDb(db);
    }
    if (poolErrors.length > 0)
      throw new AggregateError(poolErrors, 'capturing pool reported errors');
    const jobsReads = statements.filter((s) =>
      /\b(?:from|join)\s+(?:"?public"?\.)?"?jobs\b/i.test(s.text),
    );
    const plans: string[] = [];
    for (const s of jobsReads) plans.push(await explainWithoutSeqscan(s));
    return { entries, activeAccounts: [...bulk, ACTIVE, PAUSED], plans };
  }

  it('EXPLAIN of the query subscriptionHealth sends, with enable_seqscan off, looks each account up in jobs_subscription_health_idx inside a Nested Loop, not an aggregate over jobs', async () => {
    const { entries, activeAccounts, plans } = await explainSubscriptionHealth();

    expect(sorted(entries.map((e) => e.accountId))).toEqual(sorted(activeAccounts));
    expect(plans.join('\n')).toContain(HEALTH_IDX);
    const plan = required(
      plans.find((p) => p.includes(HEALTH_IDX)),
      `a plan using ${HEALTH_IDX}`,
    );
    expect(plan).toContain('Nested Loop');
    expect(plan).toMatch(PER_ACCOUNT_LOOKUP);
    expect(plans.join('\n')).not.toMatch(/HashAggregate|GroupAggregate/);
  });
});

interface Mixed {
  // Non-send kinds other than subscription_check: claimable whatever is paused.
  alwaysClaimable: string[];
  claimableSends: string[];
  claimableChecks: string[];
  accountGated: string[];
}

// Two jobs are claimed at T0 - 4000 s first, while nothing else is due, so they stay running at T0.
async function seedMixed(): Promise<Mixed> {
  // created_at far in the past, so an age taken from created_at instead of run_at shows up.
  const createdAt = ago(30 * 86_400);
  const runningInbox = await enqueueJob('process_inbox', null, { runAt: ago(5_000), createdAt });
  const runningPrompt = await enqueueJob('send_prompt', ACTIVE, { runAt: ago(4_000), createdAt });
  const running = await claimAt(ago(4_000), { leaseMs: RUNNING_LEASE_MS });
  if (sorted(running.map((j) => j.id)).join() !== sorted([runningInbox, runningPrompt]).join()) {
    throw new Error('fixture: the two running jobs were not claimed');
  }

  const job = (kind: JobKind, accountId: string | null, secondsAgo: number): Promise<string> =>
    enqueueJob(kind, accountId, { runAt: ago(secondsAgo), createdAt });

  const alwaysClaimable = [
    await job('process_inbox', null, 100),
    await job('process_inbox', PAUSED, 50),
    await job('wait_timeout', ABUSE, 200),
    await job('reroute_unmatched', null, 10),
    await job('cancel_runs', null, 250),
  ];
  const claimableSends = [
    await job('send_prompt', OFFBOARDED, 300),
    await job('send_prompt', NO_ROW, 120),
    await job('send_prompt', ACTIVE, 30),
    await job('send_prompt', ACTIVE, 15),
    await job('send_retry_prompt', ACTIVE, 20),
    await job('execute_step', ACTIVE, 25),
  ];
  const claimableChecks = [
    await job('subscription_check', PAUSED, 400),
    await job('subscription_check', ABUSE, 350),
  ];
  const accountGated = [
    await job('send_prompt', PAUSED, 900),
    await job('execute_step', ABUSE, 800),
    await job('send_retry_prompt', ABUSE, 700),
    await job('send_prompt', REAUTH, 600),
  ];
  // Not yet due: neither claimable nor backlog.
  await job('process_inbox', null, -60);
  await job('send_retry_prompt', PAUSED, -60);
  await job('retention_sweep', null, -120);

  return { alwaysClaimable, claimableSends, claimableChecks, accountGated };
}

function healthAt(now: Date): Promise<QueueHealth> {
  return inTx((tx) => queueHealth(tx, now));
}

function withSortedPrompts(h: QueueHealth): QueueHealth {
  return {
    ...h,
    queuedPromptsByAccount: h.queuedPromptsByAccount.toSorted((a, b) =>
      compareCodeUnits(a.accountId, b.accountId),
    ),
  };
}

function priorityOf(kind: string): 0 | 1 | 2 | 3 {
  if (!Object.hasOwn(KIND_SPECS, kind)) throw new Error(`unknown kind ${kind}`);
  return KIND_SPECS[kind as JobKind].priority;
}

function oldestClaimedByPriority(
  jobs: readonly ClaimedJob[],
  now: Date,
): Record<0 | 1 | 2 | 3, number> {
  const oldest: Record<0 | 1 | 2 | 3, number> = { 0: 0, 1: 0, 2: 0, 3: 0 };
  for (const j of jobs) {
    const p = priorityOf(j.kind);
    oldest[p] = Math.max(oldest[p], (now.getTime() - j.runAt.getTime()) / SECOND_MS);
  }
  return oldest;
}

async function queuedDueCount(now: Date): Promise<number> {
  const row = await t.sql
    .selectFrom('jobs')
    .select((eb) => eb.fn.countAll<string>().as('n'))
    .where('status', '=', 'queued')
    .where('run_at', '<=', now)
    .executeTakeFirstOrThrow();
  return Number(row.n);
}

// Pass the health taken at the same now first: claim moves the rows it returns to running.
async function expectClaimMatchesHealth(
  health: QueueHealth,
  claimable: readonly string[],
  now: Date,
): Promise<void> {
  const queuedDue = await queuedDueCount(now);
  const claimed = await claimAt(now, { limit: 1_000 });

  expect(sorted(claimed.map((j) => j.id))).toEqual(sorted(claimable));
  expect(claimed.length + health.pausedBacklog).toBe(queuedDue);
  expect(oldestClaimedByPriority(claimed, now)).toEqual(health.oldestQueuedSecondsByPriority);
}

function dueJob(
  kind: JobKind,
  accountId: string | null,
  secondsBefore: number,
  now: Date,
): Promise<string> {
  return enqueueJob(kind, accountId, { runAt: ago(secondsBefore, now) });
}

describe(`${OBSERVABILITY}`, () => {
  it('on a mixed fixture: oldest claimable queued age per priority from now, the account-paused backlog and the oldest running age by run_at', async () => {
    await seedMixed();

    const health = await healthAt(T0);

    expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 100, 1: 200, 2: 300, 3: 400 });
    expect(health.pausedBacklog).toBe(4);
    expect(health.oldestRunningSeconds).toBe(5_000);
  });

  it('ages follow the now argument, not the database clock', async () => {
    await seedMixed();
    const later = new Date(T0.getTime() + 60 * SECOND_MS);

    const health = await healthAt(later);

    expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 160, 1: 260, 2: 360, 3: 460 });
    expect(health.oldestRunningSeconds).toBe(5_060);
  });

  it('an older due queued row leaves oldestRunningSeconds alone, and a running job of a paused account is not paused backlog', async () => {
    // created_at 30 days back, so a running age taken from created_at instead of run_at shows up.
    const running = await enqueueJob('send_prompt', ACTIVE, {
      runAt: ago(4_000),
      createdAt: ago(30 * 86_400),
    });
    const got = await claimAt(ago(4_000), { leaseMs: RUNNING_LEASE_MS });
    expect(got.map((j) => j.id)).toEqual([running]);
    const olderQueued = await dueJob('process_inbox', null, 9_000, T0);
    await dueJob('send_prompt', ABUSE, 100, T0);
    await inTx((tx) =>
      pauseAccountUntil(tx, { accountId: ACTIVE, until: PAUSE_END, reason: 'test' }),
    );

    const health = await healthAt(T0);

    expect(health.oldestRunningSeconds).toBe(4_000);
    expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 9_000, 1: 0, 2: 0, 3: 0 });
    expect(health.pausedBacklog).toBe(1);
    await expectClaimMatchesHealth(health, [olderQueued], T0);
  });

  it('rejects an invalid now with a RangeError', async () => {
    await expect(healthAt(new Date('not a date'))).rejects.toThrow(RangeError);
  });
});

describe(`${CLAIM_PREDICATE}`, () => {
  it('the jobs claim returns at the same now are exactly the queued, due jobs queueHealth counts as claimable, and the rest is the paused backlog', async () => {
    const m = await seedMixed();

    const health = await healthAt(T0);

    expect(health.pausedBacklog).toBe(m.accountGated.length);
    await expectClaimMatchesHealth(
      health,
      [...m.alwaysClaimable, ...m.claimableSends, ...m.claimableChecks],
      T0,
    );
  });

  it('a priority whose due queued rows are all account-paused reports 0, and a job not yet due counts nowhere', async () => {
    await enqueueJob('send_prompt', PAUSED, { runAt: ago(500) });
    await enqueueJob('execute_step', ACTIVE, { runAt: ago(-30) });

    const health = await healthAt(T0);

    expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 0, 1: 0, 2: 0, 3: 0 });
    expect(health.pausedBacklog).toBe(1);
    await expectClaimMatchesHealth(health, [], T0);
  });

  it('a queued job whose run_at equals now is due: claimable when not paused, paused backlog when its account is paused', async () => {
    const claimable = await dueJob('process_inbox', null, 0, T0);
    await dueJob('send_prompt', PAUSED, 0, T0);

    const health = await healthAt(T0);

    expect(health.pausedBacklog).toBe(1);
    await expectClaimMatchesHealth(health, [claimable], T0);
  });
});

describe(`${PAUSE_EXPIRY}`, () => {
  // PAUSED's sends_paused_until is PAUSE_END (beforeEach); the check is a strict >.
  it.each([0, 1])(
    "at now = the account's sends_paused_until + %i ms its send jobs are claimable and out of the paused backlog, while paused_abuse still gates",
    async (offsetMs) => {
      const now = new Date(PAUSE_END.getTime() + offsetMs);
      const unpaused = [
        await dueJob('send_prompt', PAUSED, 500, now),
        await dueJob('execute_step', PAUSED, 400, now),
      ];
      await dueJob('send_retry_prompt', ABUSE, 300, now);

      const health = await healthAt(now);

      expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 0, 1: 0, 2: 500, 3: 0 });
      expect(health.pausedBacklog).toBe(1);
      await expectClaimMatchesHealth(health, unpaused, now);
    },
  );
});

describe(`${ROW_20_APP_PAUSE}`, () => {
  it("while '*' is paused every send kind and subscription_check move to the paused backlog, and claim returns only the other kinds", async () => {
    const m = await seedMixed();
    await inTx((tx) => pauseAppUntil(tx, { until: PAUSE_END }));

    const health = await healthAt(T0);

    expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 100, 1: 200, 2: 0, 3: 250 });
    expect(health.pausedBacklog).toBe(
      m.claimableSends.length + m.claimableChecks.length + m.accountGated.length,
    );
    expect(health.oldestRunningSeconds).toBe(5_000);
    await expectClaimMatchesHealth(health, m.alwaysClaimable, T0);
  });

  it.each([0, 1])(
    "at now = the '*' row's sends_paused_until + %i ms send kinds and subscription_check are claimable again, while reauth_required still gates",
    async (offsetMs) => {
      await inTx((tx) => pauseAppUntil(tx, { until: PAUSE_END }));
      const now = new Date(PAUSE_END.getTime() + offsetMs);
      const unpaused = [
        await dueJob('send_prompt', ACTIVE, 500, now),
        await dueJob('send_prompt', NO_ROW, 200, now),
        await dueJob('subscription_check', ACTIVE, 450, now),
      ];
      await dueJob('execute_step', REAUTH, 300, now);

      const health = await healthAt(now);

      expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 0, 1: 0, 2: 500, 3: 450 });
      expect(health.pausedBacklog).toBe(1);
      await expectClaimMatchesHealth(health, unpaused, now);
    },
  );
});

describe(`${ROW_9_ZERO}`, () => {
  it('an empty queue reports 0 for every priority, no paused backlog, no running age and no prompts', async () => {
    expect(await healthAt(T0)).toEqual({
      oldestQueuedSecondsByPriority: { 0: 0, 1: 0, 2: 0, 3: 0 },
      pausedBacklog: 0,
      oldestRunningSeconds: 0,
      queuedPromptsByAccount: [],
    });
  });

  it('done and dead rows count toward no age', async () => {
    await deadJob('process_inbox', null, ago(900));
    await doneJob('wait_timeout', null, { createdAt: ago(800), finishedAt: ago(700) });

    const health = await healthAt(T0);

    expect(health.oldestQueuedSecondsByPriority).toEqual({ 0: 0, 1: 0, 2: 0, 3: 0 });
    expect(health.oldestRunningSeconds).toBe(0);
    expect(health.pausedBacklog).toBe(0);
  });
});

describe(`${DRAIN_GAUGE}`, () => {
  it('queuedPromptsByAccount counts queued send_prompt jobs per account, not send_retry_prompt, execute_step or running prompts', async () => {
    await seedMixed();

    const health = withSortedPrompts(await healthAt(T0));

    expect(health.queuedPromptsByAccount).toEqual([
      { accountId: ACTIVE, count: 2 },
      { accountId: NO_ROW, count: 1 },
      { accountId: OFFBOARDED, count: 1 },
      { accountId: PAUSED, count: 1 },
      { accountId: REAUTH, count: 1 },
    ]);
  });
});
