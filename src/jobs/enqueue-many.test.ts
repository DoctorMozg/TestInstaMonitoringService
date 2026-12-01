import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createDb, destroyDb, pgErrorCode, sqlOf, withTx, type Db, type Tx } from '#db/connection';
import { enqueueMany } from './enqueue-many.ts';
import { KIND_SPECS, promptKey, stepKey, subcheckKey, timeoutKey, type JobKind } from './kinds.ts';
import type { NewJob } from './port.ts';

const ADR_0001_ENQUEUE_MANY =
  'ADR-0001: "one multi-row `INSERT ... ORDER BY dedupe_key ON CONFLICT (dedupe_key) DO NOTHING`; the fixed order keeps concurrent producers from deadlocking"';
const ADR_0001_SEND_ACCOUNT =
  'ADR-0001: "Enqueue of a send kind with null `account_id` is rejected."';
const ADR_0008_ROW_22 = 'ADR-0008 row 22: "`enqueueMany` (row 12\'s ordered bulk insert)"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:01:00.000Z');
const ACCT_A = 'acct-a';
// Kysely's BEGIN/COMMIT/ROLLBACK and SET statements never match, so only data statements count.
const DATA_SQL = /\b(?:inbox_events|jobs)\b/i;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const N = 2000;

type QueryFn = (...args: unknown[]) => unknown;

type Statement = { sql: string; params: number };

type Observed<T> =
  | { ok: true; value: T; statements: Statement[] }
  | { ok: false; error: unknown; statements: Statement[] };

let tdb: TestDatabase;
let counting: Db;
const log: Statement[] = [];

beforeAll(async () => {
  tdb = await startTestDatabase();
  counting = countingDb(tdb.url, log);
});

afterAll(async () => {
  // Either handle is unassigned when beforeAll failed.
  try {
    if ((counting as Db | undefined) !== undefined) await destroyDb(counting);
  } finally {
    await (tdb as TestDatabase | undefined)?.stop();
  }
});

beforeEach(async () => {
  await tdb.reset();
});

function pad4(i: number): string {
  return String(i).padStart(4, '0');
}

function acct(i: number): string {
  return `acct-${pad4(i)}`;
}

// A per-repetition prefix keeps concurrency repetitions apart without a truncate; ":" is not allowed in key parts.
function acctR(r: number, i: number): string {
  return `acct-r${String(r)}-${pad4(i)}`;
}

function range(from: number, to: number): number[] {
  return Array.from({ length: to - from }, (_, k) => from + k);
}

function subcheck(accountId: string, over: Partial<NewJob> = {}): NewJob {
  return {
    kind: 'subscription_check',
    body: { accountId },
    dedupeKey: subcheckKey(accountId, T0),
    accountId,
    runAt: T0,
    now: T0,
    envelope: { accountId },
    ...over,
  };
}

// Kysely checks a client out with pool.connect() and calls client.query, never pool.query.
function countingDb(url: string, sink: Statement[]): Db {
  const pool = new pg.Pool({ connectionString: url });
  pool.on('connect', (client) => {
    const original = (client.query as unknown as QueryFn).bind(client);
    const wrapped: QueryFn = (...args) => {
      const [first, second] = args;
      const params = Array.isArray(second) ? second.length : 0;
      if (typeof first === 'string') sink.push({ sql: first, params });
      else if (typeof first === 'object' && first !== null && 'text' in first) {
        sink.push({ sql: String(first.text), params });
      }
      return original(...args);
    };
    (client as unknown as { query: QueryFn }).query = wrapped;
  });
  return createDb(pool);
}

async function observe<T>(fn: (tx: Tx) => Promise<T>): Promise<Observed<T>> {
  let observed = undefined as Observed<T> | undefined;
  try {
    await withTx(counting, async (tx) => {
      log.length = 0;
      try {
        const value = await fn(tx);
        observed = { ok: true, value, statements: log.filter((s) => DATA_SQL.test(s.sql)) };
      } catch (error) {
        // Copy before rethrowing: the rethrow makes Kysely send ROLLBACK through the same client.
        observed = { ok: false, error, statements: log.filter((s) => DATA_SQL.test(s.sql)) };
        throw error;
      }
    });
  } catch (error) {
    if (observed?.ok !== false || observed.error !== error) throw error;
  }
  if (observed === undefined) throw new Error('observe: fn neither resolved nor rejected');
  return observed;
}

async function statementsOf<T>(
  fn: (tx: Tx) => Promise<T>,
): Promise<{ result: T; statements: Statement[] }> {
  const o = await observe(fn);
  if (!o.ok) throw o.error;
  return { result: o.value, statements: o.statements };
}

async function rejectionOf(
  fn: (tx: Tx) => Promise<unknown>,
): Promise<{ error: unknown; statements: Statement[] }> {
  const o = await observe(fn);
  if (o.ok) throw new Error(`expected a rejection, got ${JSON.stringify(o.value)}`);
  return { error: o.error, statements: o.statements };
}

function barrier(n: number): { arrive(): Promise<void>; fail(reason: unknown): void } {
  const gate = Promise.withResolvers<void>();
  // Waiters see a rejection through arrive(); this only keeps an unawaited gate from counting as unhandled.
  gate.promise.catch(() => undefined);
  let arrived = 0;
  return {
    arrive() {
      arrived += 1;
      if (arrived === n) gate.resolve();
      return gate.promise;
    },
    // A side that fails before arriving releases the other instead of leaving it waiting for the test timeout.
    fail(reason) {
      gate.reject(reason);
    },
  };
}

function describeFailure(err: unknown): string {
  return pgErrorCode(err) ?? (err instanceof Error ? err.message : String(err));
}

function messageOf(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

async function jobRows() {
  return tdb.sql.selectFrom('jobs').selectAll().orderBy('dedupe_key').execute();
}

async function jobByKey(dedupeKey: string) {
  return tdb.sql
    .selectFrom('jobs')
    .selectAll()
    .where('dedupe_key', '=', dedupeKey)
    .executeTakeFirstOrThrow();
}

async function expectNothingWritten(): Promise<void> {
  expect(await jobRows()).toHaveLength(0);
}

describe(`${ADR_0001_ENQUEUE_MANY}`, () => {
  it('one statement stores every column from the job and its kind spec', async () => {
    const jobs = [subcheck(acct(1), { runAt: T1 }), subcheck(acct(2), { runAt: T1 })];

    const { result, statements } = await statementsOf((tx) => enqueueMany(tx, jobs));

    expect(result).toEqual({ inserted: 2 });
    expect(statements).toHaveLength(1);
    expect(statements[0]?.sql).toMatch(/\bjobs\b/i);
    expect(statements[0]?.sql).toMatch(/ORDER BY\s+"?dedupe_key"?/i);
    // All rows travel as one jsonb parameter, so the bind count does not grow with the batch.
    expect(statements[0]?.params).toBe(1);
    expect(KIND_SPECS.subscription_check).toMatchObject({
      priority: 3,
      maxAttempts: 3,
      currentPayloadV: 1,
    });
    const row = await jobByKey(subcheckKey(acct(1), T0));
    expect(row.id).toMatch(UUID_RE);
    expect(row).toEqual({
      id: row.id,
      kind: 'subscription_check',
      payload: { envelope: { accountId: acct(1) }, body: { accountId: acct(1) } },
      payload_v: KIND_SPECS.subscription_check.currentPayloadV,
      account_id: acct(1),
      first_released_at: null,
      priority: KIND_SPECS.subscription_check.priority,
      run_at: T1,
      attempts: 0,
      attempt_started: false,
      max_attempts: KIND_SPECS.subscription_check.maxAttempts,
      status: 'queued',
      lease_token: null,
      lease_until: null,
      dedupe_key: subcheckKey(acct(1), T0),
      last_error: null,
      created_at: T0,
      finished_at: null,
    });
    expect((await jobByKey(subcheckKey(acct(2), T0))).account_id).toBe(acct(2));
  });

  it('50 jobs where 10 keys already exist insert 40', async () => {
    await withTx(tdb.db, (tx) =>
      enqueueMany(
        tx,
        range(0, 10).map((i) => subcheck(acct(i))),
      ),
    );
    const before = await jobRows();

    const result = await withTx(tdb.db, (tx) =>
      enqueueMany(
        tx,
        range(0, 50).map((i) => subcheck(acct(i), { now: T1 })),
      ),
    );

    expect(result).toEqual({ inserted: 40 });
    const after = await jobRows();
    expect(after).toHaveLength(50);
    const existingKeys = new Set(range(0, 10).map((i) => subcheckKey(acct(i), T0)));
    const kept = after.filter((j) => j.dedupe_key !== null && existingKeys.has(j.dedupe_key));
    expect(kept.map((j) => [j.id, j.created_at])).toEqual(before.map((j) => [j.id, T0]));
    const added = after.filter((j) => j.dedupe_key === null || !existingKeys.has(j.dedupe_key));
    expect(added.map((j) => j.created_at)).toEqual(range(10, 50).map(() => T1));
  });

  it('two concurrent calls with the same 2,000 keys in different orders produce 2,000 rows and no deadlock', async () => {
    const asc = range(0, N);
    const evens = asc.filter((i) => i % 2 === 0);
    const odds = asc.filter((i) => i % 2 === 1);
    // Each pair first touches different keys and later needs the other's: a lock cycle without a fixed order.
    const schedule: Array<[number[], number[]]> = [
      [asc, asc.toReversed()],
      [
        [...evens, ...odds],
        [...odds, ...evens],
      ],
      [[...asc.slice(N / 2), ...asc.slice(0, N / 2)], asc],
    ];

    for (const [r, [orderA, orderB]] of schedule.entries()) {
      const gate = barrier(2);
      const run = (order: number[]) =>
        withTx(tdb.db, async (tx) => {
          const jobs = order.map((i) => subcheck(acctR(r, i)));
          await gate.arrive();
          return enqueueMany(tx, jobs);
        }).catch((error: unknown) => {
          gate.fail(error);
          throw error;
        });

      const settled = await Promise.allSettled([run(orderA), run(orderB)]);

      const failures = settled.flatMap((s) =>
        s.status === 'rejected' ? [describeFailure(s.reason)] : [],
      );
      expect(failures, `repetition ${String(r)}`).toEqual([]);
      const inserted = settled.reduce(
        (sum, s) => sum + (s.status === 'fulfilled' ? s.value.inserted : 0),
        0,
      );
      expect(inserted, `repetition ${String(r)}`).toBe(N);
      const rows = await tdb.sql
        .selectFrom('jobs')
        .select(['id'])
        .where('account_id', 'like', `acct-r${String(r)}-%`)
        .execute();
      expect(rows, `repetition ${String(r)}`).toHaveLength(N);
    }
  });

  it('an in-batch duplicate key stores the first job in input order', async () => {
    const key = timeoutKey('w-first');
    const job = (waitId: string): NewJob => ({
      kind: 'wait_timeout',
      body: { waitId },
      dedupeKey: key,
      accountId: ACCT_A,
      runAt: T0,
      now: T0,
      envelope: { waitId, accountId: ACCT_A },
    });

    const result = await withTx(tdb.db, (tx) => enqueueMany(tx, [job('w-first'), job('w-second')]));

    expect(result).toEqual({ inserted: 1 });
    const rows = await jobRows();
    expect(rows.map((r) => r.payload)).toEqual([
      { envelope: { waitId: 'w-first', accountId: ACCT_A }, body: { waitId: 'w-first' } },
    ]);
  });

  it('empty input sends no statement', async () => {
    const { result, statements } = await statementsOf((tx) => enqueueMany(tx, []));

    expect(result).toEqual({ inserted: 0 });
    expect(statements).toHaveLength(0);
  });

  it('writes through the caller transaction and rolls back with it', async () => {
    const rollback = new Error('caller rolls back');
    let seen = -1;

    await expect(
      withTx(tdb.db, async (tx) => {
        await enqueueMany(tx, [subcheck(acct(1)), subcheck(acct(2))]);
        seen = (await sqlOf(tx).selectFrom('jobs').select('id').execute()).length;
        throw rollback;
      }),
    ).rejects.toBe(rollback);

    expect(seen).toBe(2);
    await expectNothingWritten();
  });
});

describe(`${ADR_0008_ROW_22}`, () => {
  it('a send kind with an accountId is stored with its kind spec', async () => {
    const runId = randomUUID();
    const job: NewJob = {
      kind: 'execute_step',
      body: { runId, cursorSeq: 0 },
      dedupeKey: stepKey(runId, 0),
      accountId: ACCT_A,
      runAt: T0,
      now: T0,
      envelope: { runId, accountId: ACCT_A },
    };

    const result = await withTx(tdb.db, (tx) => enqueueMany(tx, [job]));

    expect(result).toEqual({ inserted: 1 });
    const row = await jobByKey(stepKey(runId, 0));
    expect(row).toMatchObject({
      kind: 'execute_step',
      account_id: ACCT_A,
      priority: 2,
      max_attempts: 5,
      payload_v: 1,
    });
    expect(row.payload).toStrictEqual({
      envelope: { runId, accountId: ACCT_A },
      body: { runId, cursorSeq: 0 },
    });
  });

  it('a non-send kind with a null accountId stores an empty envelope', async () => {
    const waitId = randomUUID();
    const job: NewJob = {
      kind: 'wait_timeout',
      body: { waitId },
      dedupeKey: timeoutKey(waitId),
      accountId: null,
      runAt: T0,
      now: T0,
      envelope: {},
    };

    await withTx(tdb.db, (tx) => enqueueMany(tx, [job]));

    const row = await jobByKey(timeoutKey(waitId));
    expect(row.account_id).toBeNull();
    expect(row.priority).toBe(1);
    expect(row.payload).toStrictEqual({ envelope: {}, body: { waitId } });
  });

  it("a mixed-kind batch takes each row's spec from its own kind", async () => {
    const runId = randomUUID();
    const waitId = randomUUID();
    // Input order is the reverse of dedupe_key order, so a row paired with another row's spec shows up.
    const jobs: NewJob[] = [
      {
        kind: 'wait_timeout',
        body: { waitId },
        dedupeKey: timeoutKey(waitId),
        accountId: null,
        runAt: T0,
        now: T0,
        envelope: {},
      },
      subcheck(acct(1)),
      {
        kind: 'execute_step',
        body: { runId, cursorSeq: 0 },
        dedupeKey: stepKey(runId, 0),
        accountId: ACCT_A,
        runAt: T0,
        now: T0,
        envelope: { runId, accountId: ACCT_A },
      },
    ];

    const result = await withTx(tdb.db, (tx) => enqueueMany(tx, jobs));

    expect(result).toEqual({ inserted: 3 });
    for (const job of jobs) {
      const spec = KIND_SPECS[job.kind];
      const row = await jobByKey(job.dedupeKey);
      expect(row).toMatchObject({
        kind: job.kind,
        account_id: job.accountId,
        priority: spec.priority,
        max_attempts: spec.maxAttempts,
        payload_v: spec.currentPayloadV,
      });
      expect(row.payload).toStrictEqual({ envelope: job.envelope, body: job.body });
    }
  });
});

describe(`${ADR_0001_SEND_ACCOUNT}`, () => {
  it('rejects the whole batch before any statement', async () => {
    const waitId = randomUUID();
    const bad: NewJob = {
      kind: 'send_prompt',
      body: { waitId },
      dedupeKey: promptKey(waitId),
      accountId: null,
      runAt: T0,
      now: T0,
      envelope: { waitId },
    };

    const { error, statements } = await rejectionOf((tx) =>
      enqueueMany(tx, [subcheck(acct(1)), bad]),
    );

    expect(error).toBeInstanceOf(RangeError);
    expect(messageOf(error)).toContain('send_prompt');
    expect(messageOf(error)).toContain(promptKey(waitId));
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });
});

describe('enqueueMany rejects invalid input before any statement', () => {
  it('rejects cancellation jobs before writing any batch entries', async () => {
    const cancellation: NewJob = {
      kind: 'cancel_runs',
      body: {
        automationVersionId: randomUUID(),
        requestId: randomUUID(),
        requestedAt: T0.toISOString(),
      },
      dedupeKey: 'cancel:test',
      accountId: null,
      runAt: T0,
      now: T0,
      envelope: {},
    };
    const { error, statements } = await rejectionOf((tx) =>
      enqueueMany(tx, [subcheck(acct(1)), cancellation]),
    );
    expect(error).toBeInstanceOf(RangeError);
    expect(messageOf(error)).toContain('cancel_runs');
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });
  it.each<{ name: string; body: unknown }>([
    { name: 'an unrecognized key', body: { waitId: 'w-1', note: 'SECRET-BODY' } },
    { name: 'a wrong type', body: { waitId: 42 } },
  ])('a body with $name is a TypeError that does not echo the body', async ({ body }) => {
    const bad: NewJob = {
      kind: 'wait_timeout',
      body,
      dedupeKey: timeoutKey('w-1'),
      accountId: null,
      runAt: T0,
      now: T0,
      envelope: {},
    };

    const { error, statements } = await rejectionOf((tx) =>
      enqueueMany(tx, [subcheck(acct(1)), bad]),
    );

    expect(error).toBeInstanceOf(TypeError);
    expect(messageOf(error)).toContain('wait_timeout');
    expect(messageOf(error)).toContain(timeoutKey('w-1'));
    expect(messageOf(error)).not.toContain('SECRET-BODY');
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });

  it.each<{ name: string; over: Partial<NewJob>; fragment: string }>([
    {
      name: 'an unknown payloadV',
      over: { payloadV: 2 },
      fragment: 'subscription_check payload_v 2',
    },
    {
      name: 'an unknown kind',
      over: { kind: 'bogus' as JobKind },
      fragment: 'unknown kind "bogus"',
    },
    { name: 'an invalid runAt', over: { runAt: new Date('invalid') }, fragment: 'invalid runAt' },
    { name: 'an invalid now', over: { now: new Date('invalid') }, fragment: 'invalid now' },
    { name: 'an empty dedupeKey', over: { dedupeKey: '' }, fragment: 'empty dedupeKey' },
  ])('$name is a RangeError', async ({ over, fragment }) => {
    const bad = subcheck(acct(0), over);

    const { error, statements } = await rejectionOf((tx) =>
      enqueueMany(tx, [subcheck(acct(1)), bad]),
    );

    expect(error).toBeInstanceOf(RangeError);
    expect(messageOf(error)).toContain(fragment);
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });
});
