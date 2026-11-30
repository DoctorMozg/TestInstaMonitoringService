import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { sqlOf, withTx, type Tx } from '#db/connection';
import {
  SEND_KINDS,
  inboxKey,
  promptKey,
  retryKey,
  stepKey,
  subcheckKey,
  sweepKey,
  timeoutKey,
  type JobKind,
} from './kinds.ts';
import type { EnqueueResult, NewJob } from './port.ts';
import { enqueue } from './enqueue.ts';

const ADR_0001_ENQUEUE =
  'ADR-0001: "`enqueue(trx, job)` | `INSERT ... ON CONFLICT (dedupe_key) DO NOTHING RETURNING id`; a conflict returns "already enqueued", never raises, so the caller\'s state change is not rolled back"';
const ADR_0001_ROLLED_BACK = 'ADR-0001: "A job enqueued in a rolled-back transaction never runs."';
const ADR_0001_CONFLICT =
  'ADR-0001: "Enqueue conflict returns "already enqueued" and the caller\'s state change still commits; a legitimate second job (`retry:<wait_id>:2`, `prompt:<wait_id>` for a promoted wait) is enqueued, an exact duplicate is not."';
const ADR_0001_SEND_NULL = 'ADR-0001: "Enqueue of a send kind with null `account_id` is rejected."';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:01:00.000Z');
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;

const SEND_JOBS = {
  execute_step: { body: { runId: 'r-1', cursorSeq: 0 }, dedupeKey: stepKey('r-1', 0) },
  send_prompt: { body: { waitId: 'w-1' }, dedupeKey: promptKey('w-1') },
  send_retry_prompt: { body: { waitId: 'w-1', invalidCount: 1 }, dedupeKey: retryKey('w-1', 1) },
} satisfies Record<(typeof SEND_KINDS)[number], { body: unknown; dedupeKey: string }>;

let tdb: TestDatabase;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

function newJob(overrides: Partial<NewJob> = {}): NewJob {
  return {
    kind: 'process_inbox',
    body: { inboxEventId: 'e-1' },
    dedupeKey: inboxKey('e-1'),
    accountId: ACCT_A,
    runAt: T1,
    now: T0,
    envelope: { accountId: ACCT_A },
    ...overrides,
  };
}

function jobRows() {
  return tdb.sql
    .selectFrom('jobs')
    .selectAll()
    .orderBy('created_at')
    .orderBy('dedupe_key')
    .execute();
}

function contactRow() {
  return {
    id: randomUUID(),
    platform: 'instagram',
    account_id: ACCT_A,
    igsid: 'u-1',
    last_inbound_at: null,
  };
}

// Resolves with the rejection so a test can assert its class and message; a resolved enqueue fails.
async function enqueueError(job: NewJob): Promise<Error> {
  let result: EnqueueResult;
  try {
    result = await inTx((tx) => enqueue(tx, job));
  } catch (err) {
    if (err instanceof Error) return err;
    throw new Error(`expected an Error, got ${String(err)}`);
  }
  throw new Error(`expected enqueue to reject, got ${JSON.stringify(result)}`);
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

describe(`${ADR_0001_ENQUEUE}`, () => {
  it("writes a queued row with the kind's priority, max_attempts and current payload_v", async () => {
    const result = await inTx((tx) =>
      enqueue(
        tx,
        newJob({
          kind: 'execute_step',
          body: { runId: 'r-1', cursorSeq: 0 },
          dedupeKey: stepKey('r-1', 0),
          envelope: { runId: 'r-1', accountId: ACCT_A },
        }),
      ),
    );

    const rows = await jobRows();
    expect(rows).toHaveLength(1);
    const row = required(rows[0], 'the jobs row');
    expect(row.id).toMatch(UUID_RE);
    expect(result).toStrictEqual({ status: 'enqueued', id: row.id });
    expect(row).toEqual({
      id: row.id,
      kind: 'execute_step',
      priority: 2,
      max_attempts: 5,
      payload_v: 1,
      payload: {
        envelope: { runId: 'r-1', accountId: ACCT_A },
        body: { runId: 'r-1', cursorSeq: 0 },
      },
      status: 'queued',
      attempts: 0,
      attempt_started: false,
      run_at: T1,
      created_at: T0,
      account_id: ACCT_A,
      dedupe_key: 'step:r-1:0',
      first_released_at: null,
      lease_token: null,
      lease_until: null,
      last_error: null,
      finished_at: null,
    });
  });

  it.each([
    { kind: 'process_inbox', priority: 0, maxAttempts: 10, job: {} },
    {
      kind: 'wait_timeout',
      priority: 1,
      maxAttempts: 10,
      job: { body: { waitId: 'w-1' }, dedupeKey: timeoutKey('w-1') },
    },
    {
      kind: 'execute_step',
      priority: 2,
      maxAttempts: 5,
      job: { body: { runId: 'r-1', cursorSeq: 0 }, dedupeKey: stepKey('r-1', 0) },
    },
    {
      kind: 'subscription_check',
      priority: 3,
      maxAttempts: 3,
      job: { body: { accountId: ACCT_A }, dedupeKey: subcheckKey(ACCT_A, T0) },
    },
    {
      kind: 'retention_sweep',
      priority: 3,
      maxAttempts: 10,
      job: { body: { day: '2026-01-01' }, dedupeKey: sweepKey('2026-01-01') },
    },
  ] as const satisfies ReadonlyArray<{
    kind: JobKind;
    priority: number;
    maxAttempts: number;
    job: Partial<NewJob>;
  }>)(
    "takes priority $priority and max_attempts $maxAttempts from the kind's spec for $kind",
    async ({ kind, priority, maxAttempts, job }) => {
      await inTx((tx) => enqueue(tx, newJob({ kind, ...job })));

      const row = required((await jobRows())[0], 'the jobs row');
      expect(row.kind).toBe(kind);
      expect(row.priority).toBe(priority);
      expect(row.max_attempts).toBe(maxAttempts);
    },
  );

  it('stores the envelope as given and does not copy accountId into it', async () => {
    const result = await inTx((tx) => enqueue(tx, newJob({ envelope: {} })));

    expect(result.status).toBe('enqueued');
    const row = required((await jobRows())[0], 'the jobs row');
    expect(row.payload).toEqual({ envelope: {}, body: { inboxEventId: 'e-1' } });
    expect(row.account_id).toBe(ACCT_A);
  });

  it('accepts an explicit payloadV 1', async () => {
    const result = await inTx((tx) => enqueue(tx, newJob({ payloadV: 1 })));

    expect(result.status).toBe('enqueued');
    const rows = await jobRows();
    expect(rows).toHaveLength(1);
    expect(required(rows[0], 'the jobs row').payload_v).toBe(1);
  });

  it("enqueue over a dead row's dedupe_key returns already_enqueued", async () => {
    const deadId = randomUUID();
    await tdb.sql
      .insertInto('jobs')
      .values({
        id: deadId,
        kind: 'process_inbox',
        payload: { envelope: { accountId: ACCT_A }, body: { inboxEventId: 'e-1' } },
        payload_v: 1,
        account_id: ACCT_A,
        first_released_at: null,
        priority: 0,
        run_at: T0,
        attempts: 10,
        max_attempts: 10,
        status: 'dead',
        lease_token: null,
        lease_until: null,
        dedupe_key: inboxKey('e-1'),
        last_error: 'boom',
        created_at: T0,
        finished_at: T1,
      })
      .execute();

    const result = await inTx((tx) => enqueue(tx, newJob()));

    expect(result).toStrictEqual({ status: 'already_enqueued' });
    const rows = await jobRows();
    expect(rows).toHaveLength(1);
    const row = required(rows[0], 'the dead row');
    expect(row.id).toBe(deadId);
    expect(row.status).toBe('dead');
  });

  describe('validation', () => {
    it('rejects an accountId that disagrees with envelope.accountId', async () => {
      const err = await enqueueError(
        newJob({ accountId: ACCT_A, envelope: { accountId: ACCT_B } }),
      );

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toContain(ACCT_A);
      expect(err.message).toContain(ACCT_B);
      expect(await jobRows()).toEqual([]);
    });

    it('rejects envelope.accountId on a job with a null accountId', async () => {
      const err = await enqueueError(
        newJob({
          kind: 'retention_sweep',
          body: { day: '2026-01-01' },
          dedupeKey: sweepKey('2026-01-01'),
          accountId: null,
          envelope: { accountId: ACCT_A },
        }),
      );

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toContain('null');
      expect(err.message).toContain(ACCT_A);
      expect(await jobRows()).toEqual([]);
    });

    it('throws on a body that fails the kind schema without echoing values', async () => {
      const err = await enqueueError(newJob({ body: { inboxEventId: 4242 } }));

      expect(err).toBeInstanceOf(TypeError);
      expect(err.message).toMatch(/process_inbox payload_v 1/);
      expect(err.message).toContain('inboxEventId');
      expect(err.message).not.toContain('4242');
      expect(await jobRows()).toEqual([]);
    });

    it('rejects a payloadV with no schema', async () => {
      const err = await enqueueError(newJob({ payloadV: 2 }));

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toMatch(/payload_v 2/);
      expect(await jobRows()).toEqual([]);
    });

    it.each([1.5, 0])('rejects payloadV %s as not a positive integer', async (payloadV) => {
      const err = await enqueueError(newJob({ payloadV }));

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toMatch(/payloadV must be a positive integer/);
      expect(await jobRows()).toEqual([]);
    });

    it('rejects an invalid runAt', async () => {
      const err = await enqueueError(newJob({ runAt: new Date('not-a-date') }));

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toMatch(/runAt/);
      expect(await jobRows()).toEqual([]);
    });

    it('rejects an invalid now', async () => {
      const err = await enqueueError(newJob({ now: new Date('not-a-date') }));

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toMatch(/now must be a valid Date/);
      expect(await jobRows()).toEqual([]);
    });

    it('rejects an empty dedupeKey', async () => {
      const err = await enqueueError(newJob({ dedupeKey: '' }));

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toMatch(/dedupeKey/);
      expect(await jobRows()).toEqual([]);
    });

    it('rejects an unknown kind', async () => {
      const err = await enqueueError(newJob({ kind: 'nope' as JobKind }));

      expect(err).toBeInstanceOf(RangeError);
      expect(err.message).toMatch(/nope/);
      expect(await jobRows()).toEqual([]);
    });
  });
});

describe(`${ADR_0001_ROLLED_BACK}`, () => {
  it('leaves no row after rollback', async () => {
    const sentinel = new Error('roll back');

    const attempt = inTx(async (tx) => {
      const result = await enqueue(tx, newJob());
      expect(result.status).toBe('enqueued');
      throw sentinel;
    });

    await expect(attempt).rejects.toBe(sentinel);
    expect(await jobRows()).toEqual([]);
  });
});

describe(`${ADR_0001_CONFLICT}`, () => {
  const retryJob = (): NewJob =>
    newJob({
      kind: 'send_retry_prompt',
      body: { waitId: 'w-1', invalidCount: 1 },
      dedupeKey: retryKey('w-1', 1),
      envelope: { waitId: 'w-1', accountId: ACCT_A },
    });

  it("an exact duplicate returns already_enqueued and the caller's write still commits", async () => {
    const first = await inTx((tx) => enqueue(tx, retryJob()));

    const second = await inTx(async (tx) => {
      await sqlOf(tx).insertInto('contacts').values(contactRow()).execute();
      return enqueue(tx, retryJob());
    });

    expect(second).toStrictEqual({ status: 'already_enqueued' });
    const contacts = await tdb.sql
      .selectFrom('contacts')
      .selectAll()
      .where('igsid', '=', 'u-1')
      .execute();
    expect(contacts).toHaveLength(1);
    const rows = await tdb.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', 'retry:w-1:1')
      .execute();
    expect(rows).toHaveLength(1);
    expect(first).toStrictEqual({ status: 'enqueued', id: required(rows[0], 'the jobs row').id });
  });

  it('a concurrent enqueue of the same key waits for the first commit and returns already_enqueued', async () => {
    const job = retryJob();
    const inserted = Promise.withResolvers<EnqueueResult>();
    const gate = Promise.withResolvers<undefined>();
    const a = startTx(async (tx) => {
      const result = await enqueue(tx, job);
      inserted.resolve(result);
      await gate.promise;
      return result;
    });
    // A failure in A before its insert must fail the test instead of leaving `inserted` pending.
    void a.done.catch((err: unknown) => {
      inserted.reject(err);
    });
    let b: Started<EnqueueResult> | undefined;
    try {
      const ra = await inserted.promise;
      const aPid = await a.pid;
      b = startTx((tx) => enqueue(tx, job));
      // Observed before polling, so a B failure surfaces through blockersOf, not as an unhandled rejection.
      void b.done.catch(() => undefined);

      expect(await blockersOf(b)).toEqual([aPid]);
      expect(b.isSettled()).toBe(false);

      gate.resolve(undefined);
      await expect(b.done).resolves.toStrictEqual({ status: 'already_enqueued' });
      const rows = await jobRows();
      expect(rows).toHaveLength(1);
      expect(ra).toStrictEqual({ status: 'enqueued', id: required(rows[0], 'the jobs row').id });
    } finally {
      gate.resolve(undefined);
      await Promise.allSettled([a.done, b?.done]);
    }
  });

  it('a legitimate second job is enqueued and an exact duplicate is not', async () => {
    const jobs: NewJob[] = [
      retryJob(),
      newJob({
        kind: 'send_retry_prompt',
        body: { waitId: 'w-1', invalidCount: 2 },
        dedupeKey: retryKey('w-1', 2),
        envelope: { waitId: 'w-1', accountId: ACCT_A },
      }),
      newJob({
        kind: 'send_prompt',
        body: { waitId: 'w-1' },
        dedupeKey: promptKey('w-1'),
        envelope: { waitId: 'w-1', accountId: ACCT_A },
      }),
      newJob({
        kind: 'send_prompt',
        body: { waitId: 'w-2' },
        dedupeKey: promptKey('w-2'),
        envelope: { waitId: 'w-2', accountId: ACCT_A },
      }),
      newJob({
        kind: 'send_prompt',
        body: { waitId: 'w-1' },
        dedupeKey: promptKey('w-1'),
        envelope: { waitId: 'w-1', accountId: ACCT_A },
      }),
    ];

    const statuses: string[] = [];
    for (const job of jobs) {
      statuses.push((await inTx((tx) => enqueue(tx, job))).status);
    }

    expect(statuses).toEqual(['enqueued', 'enqueued', 'enqueued', 'enqueued', 'already_enqueued']);
    const keys = await tdb.sql
      .selectFrom('jobs')
      .select('dedupe_key')
      .orderBy('dedupe_key')
      .execute();
    expect(keys.map((k) => k.dedupe_key)).toEqual([
      'prompt:w-1',
      'prompt:w-2',
      'retry:w-1:1',
      'retry:w-1:2',
    ]);
  });
});

describe(`${ADR_0001_SEND_NULL}`, () => {
  it.each(SEND_KINDS)('rejects %s with a null accountId before inserting', async (kind) => {
    const err = await enqueueError(
      newJob({ kind, ...SEND_JOBS[kind], accountId: null, envelope: {} }),
    );

    expect(err).toBeInstanceOf(RangeError);
    expect(err.message).toMatch(/send kind .* needs an accountId/);
    expect(await jobRows()).toEqual([]);
  });

  it('accepts a non-send kind with a null accountId', async () => {
    const result = await inTx((tx) =>
      enqueue(
        tx,
        newJob({
          kind: 'retention_sweep',
          body: { day: '2026-01-01' },
          dedupeKey: sweepKey('2026-01-01'),
          accountId: null,
          envelope: {},
        }),
      ),
    );

    expect(result.status).toBe('enqueued');
    const row = required((await jobRows())[0], 'the jobs row');
    expect(row.account_id).toBeNull();
  });
});
