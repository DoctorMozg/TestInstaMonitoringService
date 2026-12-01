import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { sqlOf, withTx, type Tx } from '#db/connection';
import type { Json } from '#db/types';
import { PostCommit } from '#shared/post-commit';
import { KIND_SPECS, SEND_KINDS, type JobKind } from './kinds.ts';
import type { DeadJobInfo, JobLease, OnDeadHook } from './port.ts';
import { listDead, markDead, registerOnDead, retryDead, type DeadReason } from './dead.ts';

// The onDead registry lives per test file and each kind is registered at most once (process_inbox never),
// so Vitest retry or shuffle would break these tests; each registration site names its kind.

const ADR_0001_ON_DEAD =
  'ADR-0001: "Each kind may register `onDead(trx, job)`, run in the transaction that marks the job `dead`."';
const ADR_0001_UNREADABLE =
  'ADR-0001: "`onDead` reads only a version-stable envelope (`run_id`, `wait_id`, `account_id`, stored outside the versioned payload body) and the job\'s `dedupe_key`, so a job that died on an unreadable payload still reaches `dead`."';
const ADR_0001_ATTEMPTS =
  'ADR-0001: "`reschedule` leaves `attempts` as before claim; `fail` keeps the claim\'s increment; `retryDead` resets to `queued` with `attempts = 0`; `onDead` runs in the marking transaction."';
const ADR_0001_RETRY_DEAD =
  'ADR-0001: "`retryDead` on a send kind is refused; on another kind it clears `first_released_at`, `last_error` and `finished_at`."';
const ADR_0001_LIST_DEAD =
  'ADR-0001: "`listDead(account)` omits the account\'s `subscription_check` jobs."';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:01:00.000Z');
const T2 = new Date('2026-01-01T00:02:00.000Z');
const T3 = new Date('2026-01-01T00:03:00.000Z');
const LEASE_UNTIL = new Date('2026-01-01T00:05:00.000Z');
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const TIE_LO = '00000000-0000-4000-8000-000000000001';
const TIE_HI = '00000000-0000-4000-8000-000000000002';
const ENVELOPE = { runId: 'r-1', waitId: 'w-1', accountId: ACCT_A };

type RetryOutcome = Awaited<ReturnType<typeof retryDead>>;

let tdb: TestDatabase;
const calls: Array<{ job: DeadJobInfo; now: Date; statusInTx: string }> = [];

async function writeContact(tx: Tx, job: DeadJobInfo): Promise<void> {
  await sqlOf(tx)
    .insertInto('contacts')
    .values({
      id: randomUUID(),
      platform: 'instagram',
      account_id: job.accountId ?? ACCT_A,
      igsid: job.id,
      last_inbound_at: null,
    })
    .execute();
}

const noopHook: OnDeadHook = () => Promise.resolve();

const recordingHook: OnDeadHook = async (tx, job, now) => {
  const row = await sqlOf(tx)
    .selectFrom('jobs')
    .select('status')
    .where('id', '=', job.id)
    .executeTakeFirstOrThrow();
  await writeContact(tx, job);
  calls.push({ job, now, statusInTx: row.status });
};

const throwingHook: OnDeadHook = async (tx, job) => {
  await writeContact(tx, job);
  throw new Error('hook failed');
};

beforeAll(async () => {
  tdb = await startTestDatabase();
  registerOnDead(testDeadHooks, 'wait_timeout', recordingHook);
  registerOnDead(testDeadHooks, 'cancel_runs', throwingHook);
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
  calls.length = 0;
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

type Seed = {
  kind: JobKind;
  status: 'queued' | 'running' | 'done' | 'dead';
  id?: string;
  accountId?: string | null;
  dedupeKey?: string | null;
  payload?: unknown;
  payloadV?: number;
  attempts?: number;
  createdAt?: Date;
  lastError?: string | null;
  firstReleasedAt?: Date | null;
};

async function seedJob(s: Seed): Promise<{ id: string; leaseToken: string | null }> {
  const id = s.id ?? randomUUID();
  const running = s.status === 'running';
  const leaseToken = running ? randomUUID() : null;
  const spec = KIND_SPECS[s.kind];
  // `=== undefined`, not `??`, so an explicit null payload can be seeded.
  const payload =
    s.payload === undefined ? { envelope: ENVELOPE, body: { waitId: 'w-1' } } : s.payload;
  await tdb.sql
    .insertInto('jobs')
    .values({
      id,
      kind: s.kind,
      payload: sql<Json>`CAST(${JSON.stringify(payload)} AS jsonb)`,
      payload_v: s.payloadV ?? 1,
      account_id: s.accountId === undefined ? ACCT_A : s.accountId,
      first_released_at: s.firstReleasedAt ?? null,
      priority: spec.priority,
      run_at: T0,
      attempts: s.attempts ?? (s.status === 'queued' ? 0 : 1),
      max_attempts: spec.maxAttempts,
      status: s.status,
      lease_token: leaseToken,
      lease_until: running ? LEASE_UNTIL : null,
      dedupe_key: s.dedupeKey === undefined ? `seed:${id}` : s.dedupeKey,
      // `=== undefined`, not `??`, so an explicit null seeds a dead row with no error text.
      last_error: s.lastError === undefined ? (s.status === 'dead' ? 'boom' : null) : s.lastError,
      created_at: s.createdAt ?? T0,
      finished_at: s.status === 'done' || s.status === 'dead' ? T1 : null,
    })
    .execute();
  return { id, leaseToken };
}

async function seedRunning(s: Omit<Seed, 'status'>): Promise<JobLease> {
  const { id, leaseToken } = await seedJob({ ...s, status: 'running' });
  return { id, leaseToken: required(leaseToken, `a lease token for ${id}`) };
}

function jobRow(id: string) {
  return tdb.sql.selectFrom('jobs').selectAll().where('id', '=', id).executeTakeFirstOrThrow();
}

function contactsFor(jobId: string) {
  return tdb.sql.selectFrom('contacts').selectAll().where('igsid', '=', jobId).execute();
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
  const done = withTx(tdb.db, async (tx) => {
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

// Polls from a third connection until the tx waits on a lock; the interval only paces polling.
async function blockersOf(started: Started<unknown>): Promise<number[]> {
  const pid = await started.pid;
  const signal = AbortSignal.timeout(BLOCK_DEADLINE_MS);
  for (;;) {
    if (started.isSettled()) {
      // Surfaces the tx's real error; a tx that committed was never blocked.
      await started.done;
      throw new Error(`backend ${String(pid)} finished without waiting on a lock`);
    }
    const { rows } = await sql<{
      pids: number[];
    }>`SELECT pg_blocking_pids(${pid}) AS pids`.execute(tdb.sql);
    const pids = rows[0]?.pids ?? [];
    if (pids.length > 0) return pids;
    if (signal.aborted) {
      throw new Error(
        `backend ${String(pid)} was not blocked within ${String(BLOCK_DEADLINE_MS)} ms`,
      );
    }
    await delay(POLL_INTERVAL_MS);
  }
}

describe(`${ADR_0001_ON_DEAD}`, () => {
  it('discards hook callbacks when its savepoint rolls back while the outer transaction commits', async () => {
    const lease = await seedRunning({ kind: 'wait_timeout' });
    const hooks = createOnDeadRegistry();
    let called = 0;
    registerOnDead(hooks, 'wait_timeout', async (_tx, _job, _now, post) => {
      post.add(() => {
        called += 1;
      });
      throw new Error('hook failed after scheduling');
    });
    const post = new PostCommit();
    await inTx(async (tx) => {
      await expect(
        markDead(tx, lease, { hooks, reason: 'max_attempts', lastError: 'test', now: T2, post }),
      ).rejects.toThrow('hook failed after scheduling');
    });
    post.flush();
    expect(called).toBe(0);
    expect((await jobRow(lease.id)).status).toBe('running');
  });
  it('marks the row dead, clears the lease and runs the hook in the marking transaction', async () => {
    const lease = await seedRunning({ kind: 'wait_timeout', dedupeKey: 'timeout:w-1' });

    const result = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );

    const info: DeadJobInfo = {
      id: lease.id,
      kind: 'wait_timeout',
      dedupeKey: 'timeout:w-1',
      envelope: ENVELOPE,
      accountId: ACCT_A,
      lastError: 'boom',
    };
    expect(result).toStrictEqual({ result: 'ok', dead: { ...info, reason: 'max_attempts' } });
    expect(calls).toHaveLength(1);
    const call = required(calls[0], 'a hook call');
    expect(call.job).toStrictEqual(info);
    expect(call.now).toEqual(T2);
    expect(call.statusInTx).toBe('dead');
    expect(await jobRow(lease.id)).toMatchObject({
      status: 'dead',
      finished_at: T2,
      last_error: 'boom',
      lease_token: null,
      lease_until: null,
      attempts: 1,
    });
    expect(await contactsFor(lease.id)).toHaveLength(1);
  });

  it('rolling back the marking transaction undoes both the mark and the hook write', async () => {
    const lease = await seedRunning({ kind: 'wait_timeout', dedupeKey: 'timeout:w-1' });
    const sentinel = new Error('caller rolls back');

    await expect(
      inTx(async (tx) => {
        const result = await markDead(tx, lease, {
          hooks: testDeadHooks,
          post: new PostCommit(),
          reason: 'max_attempts',
          lastError: 'boom',
          now: T2,
        });
        expect(result.result).toBe('ok');
        throw sentinel;
      }),
    ).rejects.toBe(sentinel);

    expect(await jobRow(lease.id)).toMatchObject({
      status: 'running',
      lease_token: lease.leaseToken,
      last_error: null,
    });
    expect(await contactsFor(lease.id)).toHaveLength(0);
    // The hook ran and its write was then rolled back with the mark.
    expect(calls).toHaveLength(1);
  });

  it('a hook that throws aborts the marking transaction', async () => {
    const lease = await seedRunning({ kind: 'cancel_runs' });

    await expect(
      inTx((tx) =>
        markDead(tx, lease, {
          hooks: testDeadHooks,
          post: new PostCommit(),
          reason: 'max_attempts',
          lastError: 'boom',
          now: T2,
        }),
      ),
    ).rejects.toThrow('hook failed');

    expect((await jobRow(lease.id)).status).toBe('running');
    expect(await contactsFor(lease.id)).toHaveLength(0);
  });

  it('a hook registered after the job was enqueued still runs', async () => {
    const lease = await seedRunning({ kind: 'reroute_unmatched' });
    const lateCalls: DeadJobInfo[] = [];
    const lateHook: OnDeadHook = (_tx, job) => {
      lateCalls.push(job);
      return Promise.resolve();
    };
    registerOnDead(testDeadHooks, 'reroute_unmatched', lateHook);

    const result = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );

    expect(result.result).toBe('ok');
    expect(lateCalls).toHaveLength(1);
    expect(required(lateCalls[0], 'a late hook call').id).toBe(lease.id);
  });

  it('markDead with a stale token returns lease_lost and runs no hook', async () => {
    const lease = await seedRunning({ kind: 'wait_timeout' });

    const result = await inTx((tx) =>
      markDead(
        tx,
        { id: lease.id, leaseToken: randomUUID() },
        {
          hooks: testDeadHooks,
          post: new PostCommit(),
          reason: 'max_attempts',
          lastError: 'boom',
          now: T2,
        },
      ),
    );

    expect(result).toStrictEqual({ result: 'lease_lost' });
    expect(calls).toHaveLength(0);
    expect(await jobRow(lease.id)).toMatchObject({
      status: 'running',
      last_error: null,
      finished_at: null,
    });
  });

  it('markDead on a queued row returns lease_lost and runs no hook', async () => {
    const { id } = await seedJob({ kind: 'wait_timeout', status: 'queued' });

    const result = await inTx((tx) =>
      markDead(
        tx,
        { id, leaseToken: randomUUID() },
        {
          hooks: testDeadHooks,
          post: new PostCommit(),
          reason: 'max_attempts',
          lastError: 'boom',
          now: T2,
        },
      ),
    );

    expect(result).toStrictEqual({ result: 'lease_lost' });
    expect(calls).toHaveLength(0);
    expect(await jobRow(id)).toMatchObject({ status: 'queued', finished_at: null });
  });

  it('a second markDead on an already-dead row returns lease_lost and leaves it untouched', async () => {
    const lease = await seedRunning({ kind: 'process_inbox' });

    const first = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );
    const second = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom-2',
        now: T3,
      }),
    );

    expect(first.result).toBe('ok');
    expect(second).toStrictEqual({ result: 'lease_lost' });
    expect(await jobRow(lease.id)).toMatchObject({
      status: 'dead',
      finished_at: T2,
      last_error: 'boom',
    });
  });

  it('a kind without a hook still reaches dead', async () => {
    const lease = await seedRunning({ kind: 'process_inbox' });

    const result = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );

    expect(result.result).toBe('ok');
    expect(required(result.dead, 'the dead job info').kind).toBe('process_inbox');
    expect((await jobRow(lease.id)).status).toBe('dead');
    expect(calls).toHaveLength(0);
  });

  it('registering a kind twice throws', () => {
    registerOnDead(testDeadHooks, 'retention_sweep', noopHook);
    const again = () => {
      registerOnDead(testDeadHooks, 'retention_sweep', noopHook);
    };

    expect(again).toThrow(Error);
    expect(again).toThrow(/retention_sweep already has an onDead hook/);
    expect(again).not.toThrow(RangeError);
  });

  it('a second registration leaves the first hook in place', async () => {
    const otherCalls: DeadJobInfo[] = [];
    const otherHook: OnDeadHook = (_tx, job) => {
      otherCalls.push(job);
      return Promise.resolve();
    };
    const register = () => {
      registerOnDead(testDeadHooks, 'wait_timeout', otherHook);
    };
    expect(register).toThrow(Error);
    expect(register).not.toThrow(RangeError);
    expect(register).not.toThrow(TypeError);

    const lease = await seedRunning({ kind: 'wait_timeout' });
    const result = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );

    expect(result.result).toBe('ok');
    expect(calls).toHaveLength(1);
    expect(otherCalls).toHaveLength(0);
  });

  it('registering an unknown kind throws', () => {
    const register = () => {
      registerOnDead(testDeadHooks, 'nope' as JobKind, noopHook);
    };

    expect(register).toThrow(RangeError);
    expect(register).toThrow(/nope/);
  });

  it('registering a non-function hook throws', () => {
    const register = () => {
      registerOnDead(testDeadHooks, 'subscription_check', 'x' as unknown as OnDeadHook);
    };

    expect(register).toThrow(TypeError);
    expect(register).toThrow(/subscription_check must be a function/);
  });

  it('rejects an unknown reason and an invalid now', async () => {
    const lease = await seedRunning({ kind: 'wait_timeout' });

    const badReason = inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'nope' as DeadReason,
        lastError: 'boom',
        now: T2,
      }),
    );
    await expect(badReason).rejects.toThrow(RangeError);
    await expect(badReason).rejects.toThrow(/unknown reason "nope"/);
    const badNow = inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: new Date('x'),
      }),
    );
    await expect(badNow).rejects.toThrow(RangeError);
    await expect(badNow).rejects.toThrow(/now must be a valid Date/);

    expect(await jobRow(lease.id)).toMatchObject({
      status: 'running',
      lease_token: lease.leaseToken,
    });
    expect(calls).toHaveLength(0);
  });
});

describe(`${ADR_0001_UNREADABLE}`, () => {
  it('a job with an unreadable body still reaches dead and its hook gets the envelope', async () => {
    const lease = await seedRunning({
      kind: 'wait_timeout',
      payloadV: 99,
      payload: { envelope: ENVELOPE, body: 'garbage' },
    });

    const result = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'unknown_payload_v',
        lastError: 'unknown_payload_v',
        now: T2,
      }),
    );

    expect(result.result).toBe('ok');
    const dead = required(result.dead, 'the dead job info');
    expect(dead.envelope).toStrictEqual(ENVELOPE);
    expect(dead.reason).toBe('unknown_payload_v');
    expect(required(calls[0], 'a hook call').job.envelope).toStrictEqual(ENVELOPE);
    expect((await jobRow(lease.id)).status).toBe('dead');
  });

  it('a malformed envelope yields only its string fields', async () => {
    const lease = await seedRunning({
      kind: 'wait_timeout',
      payload: { envelope: { runId: 7, waitId: 'w-9', extra: 'x' }, body: null },
    });

    const result = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );

    expect(result.result).toBe('ok');
    expect(required(result.dead, 'the dead job info').envelope).toStrictEqual({ waitId: 'w-9' });
  });

  it.each([
    { body: 'garbage' },
    { envelope: null, body: null },
    { envelope: [], body: null },
    { envelope: 'x', body: null },
  ])('a missing or non-object envelope in %j yields an empty envelope', async (payload) => {
    const lease = await seedRunning({ kind: 'process_inbox', payload });

    const result = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );

    expect(result.result).toBe('ok');
    expect(required(result.dead, 'the dead job info').envelope).toStrictEqual({});
    expect((await jobRow(lease.id)).status).toBe('dead');
  });
});

// Only the retryDead and onDead halves; reschedule and fail are covered with the claim operations.
describe(`${ADR_0001_ATTEMPTS}`, () => {
  it('retryDead resets a dead row to queued with attempts = 0 after onDead ran in the marking transaction', async () => {
    const lease = await seedRunning({ kind: 'wait_timeout', attempts: 10 });

    const marked = await inTx((tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'boom',
        now: T2,
      }),
    );
    expect(marked.result).toBe('ok');
    expect(calls).toHaveLength(1);
    expect(required(calls[0], 'a hook call').statusInTx).toBe('dead');

    const outcome = await inTx((tx) => retryDead(tx, { id: lease.id, accountId: ACCT_A, now: T3 }));

    expect(outcome).toBe('retried');
    expect(await jobRow(lease.id)).toMatchObject({ status: 'queued', attempts: 0 });
  });
});

describe(`${ADR_0001_RETRY_DEAD}`, () => {
  it.each(SEND_KINDS)('refuses a dead %s, including for the operator', async (kind) => {
    const { id } = await seedJob({ kind, status: 'dead' });
    const before = await jobRow(id);

    const asAccount = await inTx((tx) => retryDead(tx, { id, accountId: ACCT_A, now: T3 }));
    const asOperator = await inTx((tx) => retryDead(tx, { id, accountId: null, now: T3 }));

    expect(asAccount).toBe('send_kind_refused');
    expect(asOperator).toBe('send_kind_refused');
    expect(before).toMatchObject({ status: 'dead', last_error: 'boom', finished_at: T1 });
    expect(await jobRow(id)).toEqual(before);
  });

  it('on another kind it clears first_released_at, last_error and finished_at', async () => {
    const { id } = await seedJob({
      kind: 'process_inbox',
      status: 'dead',
      attempts: 10,
      firstReleasedAt: T0,
      dedupeKey: 'inbox:e-1',
    });
    // A stale lease on the dead row makes the lease-cleared assertions below meaningful.
    await tdb.sql
      .updateTable('jobs')
      .set({ lease_token: randomUUID(), lease_until: LEASE_UNTIL })
      .where('id', '=', id)
      .execute();

    const outcome = await inTx((tx) => retryDead(tx, { id, accountId: ACCT_A, now: T3 }));

    expect(outcome).toBe('retried');
    expect(await jobRow(id)).toMatchObject({
      id,
      status: 'queued',
      attempts: 0,
      run_at: T3,
      first_released_at: null,
      last_error: null,
      finished_at: null,
      lease_token: null,
      lease_until: null,
      dedupe_key: 'inbox:e-1',
      created_at: T0,
    });
  });

  it('the operator scope retries a dead job with no account', async () => {
    const { id } = await seedJob({ kind: 'retention_sweep', status: 'dead', accountId: null });

    const asAccount = await inTx((tx) => retryDead(tx, { id, accountId: ACCT_A, now: T3 }));
    expect(asAccount).toBe('not_found');
    expect((await jobRow(id)).status).toBe('dead');

    const asOperator = await inTx((tx) => retryDead(tx, { id, accountId: null, now: T3 }));
    expect(asOperator).toBe('retried');
  });

  it('the operator scope also reaches an account-owned dead job', async () => {
    const { id } = await seedJob({ kind: 'process_inbox', status: 'dead', accountId: ACCT_B });

    const outcome = await inTx((tx) => retryDead(tx, { id, accountId: null, now: T3 }));

    expect(outcome).toBe('retried');
    expect((await jobRow(id)).status).toBe('queued');
  });

  it("another account's dead job is not found", async () => {
    const { id } = await seedJob({ kind: 'process_inbox', status: 'dead', accountId: ACCT_B });

    const outcome = await inTx((tx) => retryDead(tx, { id, accountId: ACCT_A, now: T3 }));

    expect(outcome).toBe('not_found');
    expect((await jobRow(id)).status).toBe('dead');
  });

  it('rows that are not dead, and unknown ids, are not found', async () => {
    const statuses = ['queued', 'running', 'done'] as const;
    const seeded = await Promise.all(
      statuses.map(async (status) => ({
        status,
        id: (await seedJob({ kind: 'process_inbox', status })).id,
      })),
    );

    for (const { status, id } of seeded) {
      const outcome = await inTx((tx) => retryDead(tx, { id, accountId: ACCT_A, now: T3 }));
      expect(outcome).toBe('not_found');
      expect((await jobRow(id)).status).toBe(status);
    }
    const unknown = await inTx((tx) =>
      retryDead(tx, { id: randomUUID(), accountId: ACCT_A, now: T3 }),
    );
    expect(unknown).toBe('not_found');
  });

  it('rejects an invalid now', async () => {
    const { id } = await seedJob({ kind: 'process_inbox', status: 'dead', accountId: ACCT_A });

    const badNow = inTx((tx) => retryDead(tx, { id, accountId: ACCT_A, now: new Date('x') }));
    await expect(badNow).rejects.toThrow(RangeError);
    await expect(badNow).rejects.toThrow(/now must be a valid Date/);

    expect((await jobRow(id)).status).toBe('dead');
  });

  it('rejects an empty accountId', async () => {
    const { id } = await seedJob({ kind: 'process_inbox', status: 'dead' });

    const emptyAccount = inTx((tx) => retryDead(tx, { id, accountId: '', now: T3 }));
    await expect(emptyAccount).rejects.toThrow(RangeError);
    await expect(emptyAccount).rejects.toThrow(/accountId must be a non-empty string or null/);

    expect((await jobRow(id)).status).toBe('dead');
  });

  it('a concurrent retry of the same job waits for the first commit and finds nothing to retry', async () => {
    const { id } = await seedJob({ kind: 'process_inbox', status: 'dead', accountId: ACCT_A });
    const retried = Promise.withResolvers<RetryOutcome>();
    const gate = Promise.withResolvers<undefined>();
    const a = startTx(async (tx) => {
      const outcome = await retryDead(tx, { id, accountId: ACCT_A, now: T3 });
      retried.resolve(outcome);
      await gate.promise;
      return outcome;
    });
    // A failure in A before its retry must fail the test instead of leaving `retried` pending.
    void a.done.catch((err: unknown) => {
      retried.reject(err);
    });
    let b: Started<RetryOutcome> | undefined;
    try {
      const ra = await retried.promise;
      const aPid = await a.pid;
      b = startTx((tx) => retryDead(tx, { id, accountId: ACCT_A, now: T3 }));
      // Observed before polling, so a B failure surfaces through blockersOf, not as an unhandled rejection.
      void b.done.catch(() => undefined);

      expect(await blockersOf(b)).toEqual([aPid]);
      expect(b.isSettled()).toBe(false);

      gate.resolve(undefined);
      expect(ra).toBe('retried');
      await expect(a.done).resolves.toBe('retried');
      await expect(b.done).resolves.toBe('not_found');
      expect(await jobRow(id)).toMatchObject({ status: 'queued', attempts: 0 });
    } finally {
      gate.resolve(undefined);
      await Promise.allSettled([a.done, b?.done]);
    }
  });
});

describe(`${ADR_0001_LIST_DEAD}`, () => {
  it("omits the account's subscription_check jobs", async () => {
    const inbox = await seedJob({
      kind: 'process_inbox',
      status: 'dead',
      createdAt: T1,
      lastError: null,
    });
    await seedJob({ kind: 'subscription_check', status: 'dead', createdAt: T2 });
    const prompt = await seedJob({
      kind: 'send_prompt',
      status: 'dead',
      createdAt: T3,
      dedupeKey: 'prompt:w-1',
    });
    await seedJob({ kind: 'process_inbox', status: 'queued' });
    await seedJob({ kind: 'process_inbox', status: 'dead', accountId: ACCT_B });
    await seedJob({ kind: 'retention_sweep', status: 'dead', accountId: null });

    const views = await inTx((tx) => listDead(tx, ACCT_A, { limit: 10 }));

    expect(views.map((v) => v.id)).toEqual([prompt.id, inbox.id]);
    expect(views[0]).toStrictEqual({
      id: prompt.id,
      kind: 'send_prompt',
      dedupeKey: 'prompt:w-1',
      accountId: ACCT_A,
      attempts: 1,
      lastError: 'boom',
      createdAt: T3,
      finishedAt: T1,
    });
    expect(required(views[1], 'the second view').lastError).toBeNull();
  });

  it('pages by (created_at, id) descending', async () => {
    await seedJob({ kind: 'process_inbox', status: 'dead', id: TIE_LO, createdAt: T1 });
    await seedJob({ kind: 'process_inbox', status: 'dead', id: TIE_HI, createdAt: T1 });
    const newest = await seedJob({ kind: 'process_inbox', status: 'dead', createdAt: T2 });

    const page1 = await inTx((tx) => listDead(tx, ACCT_A, { limit: 2 }));
    const page2 = await inTx((tx) =>
      listDead(tx, ACCT_A, { limit: 2, after: { createdAt: T1, id: TIE_HI } }),
    );

    expect(page1.map((v) => v.id)).toEqual([newest.id, TIE_HI]);
    expect(page2.map((v) => v.id)).toEqual([TIE_LO]);
  });

  it('rejects a limit that is not a positive integer and an invalid cursor date', async () => {
    const zeroLimit = inTx((tx) => listDead(tx, ACCT_A, { limit: 0 }));
    await expect(zeroLimit).rejects.toThrow(RangeError);
    await expect(zeroLimit).rejects.toThrow(/limit/);
    const fractionalLimit = inTx((tx) => listDead(tx, ACCT_A, { limit: 1.5 }));
    await expect(fractionalLimit).rejects.toThrow(RangeError);
    await expect(fractionalLimit).rejects.toThrow(/limit/);
    const badCursor = inTx((tx) =>
      listDead(tx, ACCT_A, { limit: 1, after: { createdAt: new Date('x'), id: TIE_LO } }),
    );
    await expect(badCursor).rejects.toThrow(RangeError);
    await expect(badCursor).rejects.toThrow(/createdAt/);
  });

  it('rejects an empty accountId', async () => {
    const emptyAccount = inTx((tx) => listDead(tx, '', { limit: 10 }));
    await expect(emptyAccount).rejects.toThrow(RangeError);
    await expect(emptyAccount).rejects.toThrow(/accountId must be a non-empty string/);
  });
});
