import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { pgErrorCode, sqlOf, withTx, type Tx } from './connection.ts';
import type { RunEndReason } from './enums.ts';
import {
  advanceRun,
  countLiveRunsOfVersion,
  endRun,
  getRun,
  insertRun,
  listLiveRunsOfVersion,
  rekeyRunsContact,
  setRunContact,
  type NewRun,
  type RunRecord,
} from './runs.ts';

const ADR_0001_CAS =
  'ADR-0001: "every run transition is `UPDATE runs SET cursor = ..., cursor_seq = cursor_seq + 1, version = version + 1 WHERE id = $1 AND version = $2`; 0 rows means another worker moved the run and the step is a no-op."';
const ADR_0001_TWO_WORKERS =
  'ADR-0001 Confirmation: "two workers advancing one run: one wins the `version` CAS."';
const ADR_0001_40001 =
  'ADR-0001: "A serialization failure (SQLSTATE 40001) is treated as a lost CAS, not an error"';
const ADR_0003_DEDUPE =
  'ADR-0003: "A redelivered trigger hits `ON CONFLICT DO NOTHING` on the run insert" ... "A `once_key` conflict is also recorded `deduped`."';
const ADR_0008_ROW_1_3 =
  'ADR-0008 rows 1 and 3: "One table `CHECK` pairs each status with its allowed reasons" ... "Clock-written in the same CAS that sets a terminal status"';
const ADR_0008_ROW_7 =
  'ADR-0008 row 7: "`runs (automation_version_id, created_at) WHERE status = \'active\'` for the `cancel_runs` scan"';
const ADR_0002_REKEY =
  'ADR-0002: "re-keys every `open` or `queued` wait of the old key in that account, and their runs"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:05:00.000Z');
const T2 = new Date('2026-01-01T00:10:00.000Z');
const A = randomUUID();
const V1 = randomUUID();
const V2 = randomUUID();

type TerminalStatus = 'ended' | 'failed' | 'cancelled';
// ADR-0008 row 1's status/end_reason pairs (the design doc's runs.end_reason row),
// kept apart from enums.ts so endRun has its own oracle.
const ADR_TERMINAL_PAIRS: [TerminalStatus, RunEndReason][] = [
  ['ended', 'completed'],
  ['ended', 'timed_out'],
  ['ended', 'invalid_exhausted'],
  ['ended', 'queue_full'],
  ['ended', 'window_guard'],
  ['ended', 'policy_migration'],
  ['failed', 'send_failed'],
  ['failed', 'window_closed'],
  ['cancelled', 'cancelled'],
];

let tdb: TestDatabase;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

// The automation goes in before its versions; the deferred FK allows that order.
function resetBeforeEach(): void {
  beforeEach(async () => {
    await tdb.reset();
    await tdb.sql.transaction().execute(async (trx) => {
      await trx
        .insertInto('automations')
        .values({ id: A, account_id: 'acc-1', name: 'a', current_version_id: V2, created_at: T0 })
        .execute();
      await trx
        .insertInto('automation_versions')
        .values([
          { id: V1, automation_id: A, version: 1, definition: {}, created_at: T0 },
          { id: V2, automation_id: A, version: 2, definition: {}, created_at: T0 },
        ])
        .execute();
    });
  });
}

function newRun(over: Partial<NewRun> = {}): NewRun {
  return {
    id: randomUUID(),
    automationId: A,
    automationVersionId: V1,
    platform: 'instagram',
    accountId: 'acc-1',
    triggerCommentId: 'c1',
    triggerParentCommentId: null,
    postId: 'p1',
    contactIgsid: 'igsid-1',
    triggerAuthorId: 'u1',
    triggerCommentAt: T0,
    // A fresh key per run, so several runs in one test never dedupe by accident.
    triggerKey: randomUUID(),
    onceKey: null,
    now: T0,
    ...over,
  };
}

function freshRecord({ now, ...fields }: NewRun): RunRecord {
  return {
    ...fields,
    cursor: 0,
    cursorSeq: 0,
    version: 0,
    status: 'active',
    endReason: null,
    endedAt: null,
    context: {},
    contextRedactedAt: null,
    createdAt: now,
  };
}

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

async function insert(over: Partial<NewRun> = {}): Promise<RunRecord> {
  const run = await inTx((tx) => insertRun(tx, newRun(over)));
  if (run === null) throw new Error('fixture insertRun was deduped');
  return run;
}

function read(id: string): Promise<RunRecord | null> {
  return inTx((tx) => getRun(tx, id));
}

async function rejectionOf(p: Promise<unknown>): Promise<unknown> {
  try {
    await p;
  } catch (err) {
    return err;
  }
  throw new Error('expected the promise to reject, but it resolved');
}

// 'accepted', or '<SQLSTATE> <constraint>', so one toBe names the constraint that fired.
async function outcome(p: Promise<unknown>): Promise<string> {
  try {
    await p;
    return 'accepted';
  } catch (err) {
    const constraint =
      typeof err === 'object' && err !== null && 'constraint' in err ? err.constraint : undefined;
    const suffix = typeof constraint === 'string' ? ` ${constraint}` : '';
    return `${pgErrorCode(err) ?? String(err)}${suffix}`;
  }
}

async function errorOf<E extends Error>(
  p: Promise<unknown>,
  type: new (...args: never[]) => E,
): Promise<string> {
  const err = await rejectionOf(p);
  if (!(err instanceof type)) throw new Error(`expected a ${type.name}, got ${String(err)}`);
  return err.message;
}

describe(`${ADR_0003_DEDUPE}`, () => {
  resetBeforeEach();

  it.each<[string, Partial<NewRun>]>([
    ['null nullable columns', {}],
    [
      'a parent comment id and a once_key',
      { triggerParentCommentId: 'pc1', onceKey: 'A:ig:p1:u1' },
    ],
  ])(
    'insertRun starts a run at cursor 0 with an empty context, round-tripping %s',
    async (_, over) => {
      const run = newRun(over);

      const record = await inTx((tx) => insertRun(tx, run));

      expect(record).toEqual(freshRecord(run));
      expect(await read(run.id)).toEqual(freshRecord(run));
    },
  );

  it('getRun returns null for an unknown id', async () => {
    expect(await read(randomUUID())).toBeNull();
  });

  it('getRun rejects a run whose context is not an object', async () => {
    const run = await insert();
    await sql`UPDATE runs SET context = '[]'::jsonb WHERE id = ${run.id}`.execute(tdb.sql);

    expect(await errorOf(read(run.id), TypeError)).toMatch(/runs\.context is not an object/);
  });

  it('a redelivered trigger_key is deduped', async () => {
    await insert({ triggerKey: 'tk-1' });

    const second = await inTx((tx) => insertRun(tx, newRun({ triggerKey: 'tk-1' })));

    expect(second).toBeNull();
    expect(await tdb.sql.selectFrom('runs').select('id').execute()).toHaveLength(1);
  });

  it('a second run with the same once_key and a new trigger_key is deduped', async () => {
    await insert({ onceKey: 'A:ig:p1:u1', triggerKey: 'tk-1' });

    const second = await inTx((tx) =>
      insertRun(tx, newRun({ onceKey: 'A:ig:p1:u1', triggerKey: 'tk-2' })),
    );

    expect(second).toBeNull();
    expect(await tdb.sql.selectFrom('runs').select('id').execute()).toHaveLength(1);
  });

  it('two runs with a null once_key both insert', async () => {
    const first = await inTx((tx) => insertRun(tx, newRun({ onceKey: null })));
    const second = await inTx((tx) => insertRun(tx, newRun({ onceKey: null })));

    expect(first).not.toBeNull();
    expect(second).not.toBeNull();
  });

  it('insertRun rejects a version of another automation', async () => {
    const mismatched = newRun({ automationVersionId: randomUUID() });

    expect(await outcome(inTx((tx) => insertRun(tx, mismatched)))).toBe(
      '23503 runs_automation_id_automation_version_id_fkey',
    );
  });
});

describe(`${ADR_0001_CAS}`, () => {
  resetBeforeEach();

  it('advanceRun moves the cursor and bumps cursor_seq and version', async () => {
    const run = await insert();

    const moved = await inTx((tx) =>
      advanceRun(tx, { id: run.id, expectedVersion: 0, nextCursor: 1 }),
    );

    expect(moved).toMatchObject({ cursor: 1, cursorSeq: 1, version: 1, context: {} });
    expect(await read(run.id)).toEqual(moved);
  });

  it('a stale expectedVersion returns null and leaves the row', async () => {
    const run = await insert();
    await inTx((tx) => advanceRun(tx, { id: run.id, expectedVersion: 0, nextCursor: 1 }));

    const stale = await inTx((tx) =>
      advanceRun(tx, { id: run.id, expectedVersion: 0, nextCursor: 2 }),
    );
    const unknown = await inTx((tx) =>
      advanceRun(tx, { id: randomUUID(), expectedVersion: 0, nextCursor: 1 }),
    );

    expect(stale).toBeNull();
    expect(unknown).toBeNull();
    expect(await read(run.id)).toMatchObject({ cursor: 1, cursorSeq: 1, version: 1 });
  });

  // expectedVersion 1 matches the ended row, so only the status fence can make this a lost CAS.
  it.each<[TerminalStatus, RunEndReason]>([
    ['ended', 'completed'],
    ['failed', 'send_failed'],
    ['cancelled', 'cancelled'],
  ])(
    'advanceRun on a run already %s, with its current version, is a lost CAS and leaves the row',
    async (status, endReason) => {
      const run = await insert();
      const ended = await inTx((tx) =>
        endRun(tx, { id: run.id, expectedVersion: 0, status, endReason, now: T1 }),
      );

      const moved = await inTx((tx) =>
        advanceRun(tx, { id: run.id, expectedVersion: 1, nextCursor: 1 }),
      );
      const collected = await inTx((tx) =>
        advanceRun(tx, {
          id: run.id,
          expectedVersion: 1,
          nextCursor: 2,
          contextSet: { key: 'email', value: 'a@b.co' },
        }),
      );

      expect(ended).toMatchObject({ status, version: 1 });
      expect(moved).toBeNull();
      expect(collected).toBeNull();
      expect(await read(run.id)).toEqual(ended);
    },
  );

  it('contextSet writes the collected value with jsonb_set in the same CAS', async () => {
    const run = await insert();
    const awkwardKey = 'a,b"{}\\';

    await inTx((tx) =>
      advanceRun(tx, {
        id: run.id,
        expectedVersion: 0,
        nextCursor: 1,
        contextSet: { key: 'email', value: 'a@b.co' },
      }),
    );
    const final = await inTx((tx) =>
      advanceRun(tx, {
        id: run.id,
        expectedVersion: 1,
        nextCursor: 2,
        contextSet: { key: awkwardKey, value: '{"x":1}' },
      }),
    );

    // The JSON-looking value stays a string; the key is one top-level key, not a path.
    expect(final?.context).toEqual({ email: 'a@b.co', [awkwardKey]: '{"x":1}' });
    expect(final?.version).toBe(2);
    expect((await read(run.id))?.context).toEqual({ email: 'a@b.co', [awkwardKey]: '{"x":1}' });
  });

  it('advanceRun rejects a cursor that is not a non-negative integer', async () => {
    const run = await insert();
    const advance = (nextCursor: number) =>
      inTx((tx) => advanceRun(tx, { id: run.id, expectedVersion: 0, nextCursor }));

    expect(await errorOf(advance(-1), RangeError)).toMatch(/advanceRun: nextCursor.*: -1$/);
    expect(await errorOf(advance(1.5), RangeError)).toMatch(/nextCursor.*: 1\.5$/);
    expect(await read(run.id)).toMatchObject({ cursor: 0, version: 0 });
  });
});

describe(`${ADR_0008_ROW_1_3}`, () => {
  resetBeforeEach();

  it.each(ADR_TERMINAL_PAIRS)(
    'endRun writes status, reason and ended_at: %s / %s',
    async (status, endReason) => {
      const run = await insert();

      const ended = await inTx((tx) =>
        endRun(tx, { id: run.id, expectedVersion: 0, status, endReason, now: T1 }),
      );

      expect(ended).toMatchObject({
        status,
        endReason,
        endedAt: T1,
        version: 1,
        cursorSeq: 1,
        cursor: 0,
      });
      expect(await read(run.id)).toEqual(ended);
    },
  );

  it('endRun rejects a reason the status does not allow, before writing', async () => {
    const run = await insert();
    const end = (status: TerminalStatus, endReason: RunEndReason) =>
      inTx((tx) => endRun(tx, { id: run.id, expectedVersion: 0, status, endReason, now: T1 }));

    expect(await errorOf(end('cancelled', 'completed'), RangeError)).toMatch(
      /end reason completed is not allowed for status cancelled/,
    );
    expect(await errorOf(end('active' as 'ended', 'completed'), RangeError)).toMatch(
      /not allowed for status active/,
    );
    expect(await read(run.id)).toMatchObject({ status: 'active', endReason: null, version: 0 });
  });

  it('endRun on a stale version returns null', async () => {
    const run = await insert();
    await inTx((tx) =>
      endRun(tx, {
        id: run.id,
        expectedVersion: 0,
        status: 'ended',
        endReason: 'completed',
        now: T1,
      }),
    );

    const stale = await inTx((tx) =>
      endRun(tx, {
        id: run.id,
        expectedVersion: 0,
        status: 'cancelled',
        endReason: 'cancelled',
        now: T2,
      }),
    );

    expect(stale).toBeNull();
    expect(await read(run.id)).toMatchObject({
      status: 'ended',
      endReason: 'completed',
      endedAt: T1,
      version: 1,
    });
  });

  // expectedVersion 1 matches the ended row, so only the status fence keeps ended_at written once.
  it.each<[TerminalStatus, RunEndReason]>([
    ['ended', 'completed'],
    ['failed', 'window_closed'],
    ['cancelled', 'cancelled'],
  ])(
    'endRun on a run already %s, with its current version, returns null and keeps the first ended_at',
    async (status, endReason) => {
      const run = await insert();
      const ended = await inTx((tx) =>
        endRun(tx, { id: run.id, expectedVersion: 0, status, endReason, now: T1 }),
      );

      const rewritten = await inTx((tx) =>
        endRun(tx, {
          id: run.id,
          expectedVersion: 1,
          status: 'cancelled',
          endReason: 'cancelled',
          now: T2,
        }),
      );

      expect(ended).toMatchObject({ status, endReason, endedAt: T1, version: 1 });
      expect(rewritten).toBeNull();
      expect(await read(run.id)).toEqual(ended);
    },
  );

  it('the pairing CHECK rejects a mismatch written directly', async () => {
    const run = await insert();
    const update = tdb.sql
      .updateTable('runs')
      .set({ status: 'failed', end_reason: 'completed', ended_at: T1 })
      .where('id', '=', run.id)
      .execute();

    expect(await outcome(update)).toBe('23514 runs_status_end_reason_check');
  });
});

describe(`${ADR_0001_TWO_WORKERS}`, () => {
  resetBeforeEach();

  // Returns as soon as a backend of this database waits on an ungranted lock; gives up after ~5s.
  async function waitForLockWaiter(): Promise<void> {
    for (let i = 0; i < 500; i++) {
      const { rows } = await sql<{ n: number }>`
        SELECT count(*)::int AS n FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
        WHERE NOT l.granted AND a.datname = current_database()
      `.execute(tdb.sql);
      if ((rows[0]?.n ?? 0) > 0) return;
      await sleep(10);
    }
    throw new Error('no backend waited on the row lock after 500 polls');
  }

  it('two concurrent advanceRun with one expectedVersion: exactly one returns the row', async () => {
    const run = await insert();
    const aDone = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();

    const a = withTx(tdb.db, async (tx) => {
      const r = await advanceRun(tx, { id: run.id, expectedVersion: 0, nextCursor: 1 });
      aDone.resolve();
      await release.promise;
      return r;
    });
    await Promise.race([aDone.promise, a]);
    // A holds the row lock uncommitted, so B blocks until A commits.
    const b = withTx(tdb.db, (tx) =>
      advanceRun(tx, { id: run.id, expectedVersion: 0, nextCursor: 2 }),
    );
    try {
      await waitForLockWaiter();
    } finally {
      release.resolve();
      // Settles b even when the poll threw, so no rejection goes unhandled.
      await Promise.allSettled([a, b]);
    }
    const results = await Promise.all([a, b]);

    const winners = results.filter((r) => r !== null);
    expect(winners).toHaveLength(1);
    expect(winners[0]?.cursor).toBe(1);
    expect(await read(run.id)).toMatchObject({ version: 1, cursorSeq: 1, cursor: 1 });
  });
});

describe(`${ADR_0001_40001}`, () => {
  resetBeforeEach();

  // A REPEATABLE READ snapshot taken before a committed concurrent bump makes the CAS raise 40001.
  async function afterConcurrentBump<T>(id: string, fn: (tx: Tx) => Promise<T>): Promise<T> {
    return withTx(tdb.db, async (tx) => {
      await sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`.execute(sqlOf(tx));
      await getRun(tx, id);
      await tdb.sql
        .updateTable('runs')
        .set((eb) => ({ version: eb('version', '+', 1) }))
        .where('id', '=', id)
        .execute();
      return fn(tx);
    });
  }

  it('premise: under this setup the CAS UPDATE itself raises 40001', async () => {
    const run = await insert();

    const code = await afterConcurrentBump(run.id, async (tx) => {
      // Kysely rejects COMMIT of an aborted tx, so roll back to a savepoint to keep it committable.
      await sql`SAVEPOINT premise`.execute(sqlOf(tx));
      const error = await rejectionOf(
        sqlOf(tx)
          .updateTable('runs')
          .set((eb) => ({
            cursor: 1,
            cursor_seq: eb('cursor_seq', '+', 1),
            version: eb('version', '+', 1),
          }))
          .where('id', '=', run.id)
          .where('version', '=', 0)
          .execute(),
      );
      await sql`ROLLBACK TO SAVEPOINT premise`.execute(sqlOf(tx));
      return pgErrorCode(error);
    });

    expect(code).toBe('40001');
  });

  it('a serialization failure in advanceRun returns null', async () => {
    const run = await insert();

    const result = await afterConcurrentBump(run.id, (tx) =>
      advanceRun(tx, { id: run.id, expectedVersion: 0, nextCursor: 1 }),
    );

    expect(result).toBeNull();
    expect(await read(run.id)).toMatchObject({ version: 1, cursor: 0, cursorSeq: 0 });
  });

  it('a serialization failure in endRun returns null', async () => {
    const run = await insert();

    const result = await afterConcurrentBump(run.id, (tx) =>
      endRun(tx, {
        id: run.id,
        expectedVersion: 0,
        status: 'cancelled',
        endReason: 'cancelled',
        now: T1,
      }),
    );

    expect(result).toBeNull();
    expect(await read(run.id)).toMatchObject({
      status: 'active',
      endReason: null,
      endedAt: null,
      version: 1,
      cursorSeq: 0,
    });
  });

  // A malformed id fails the uuid cast inside the CAS with 22P02, which must not read as a lost CAS.
  it('advanceRun propagates an error that is not a serialization failure', async () => {
    const err = await rejectionOf(
      inTx((tx) => advanceRun(tx, { id: 'not-a-uuid', expectedVersion: 0, nextCursor: 1 })),
    );

    expect(pgErrorCode(err)).toBe('22P02');
  });

  it('endRun propagates an error that is not a serialization failure', async () => {
    const err = await rejectionOf(
      inTx((tx) =>
        endRun(tx, {
          id: 'not-a-uuid',
          expectedVersion: 0,
          status: 'ended',
          endReason: 'completed',
          now: T1,
        }),
      ),
    );

    expect(pgErrorCode(err)).toBe('22P02');
  });
});

describe(`${ADR_0002_REKEY}`, () => {
  resetBeforeEach();

  it('setRunContact sets the contact without a version bump', async () => {
    const run = await insert();

    await inTx((tx) => setRunContact(tx, run.id, 'igsid-2'));

    expect(await read(run.id)).toMatchObject({ contactIgsid: 'igsid-2', version: 0 });
    expect(
      await errorOf(
        inTx((tx) => setRunContact(tx, randomUUID(), 'igsid-2')),
        Error,
      ),
    ).toMatch(/no run with id/);
  });

  it('rekeyRunsContact rewrites only the listed runs without a version bump; an empty list is a no-op', async () => {
    const r1 = await insert({ contactIgsid: 'old' });
    const r2 = await insert({ contactIgsid: 'old' });
    const r3 = await insert({ contactIgsid: 'old' });
    const records = () => Promise.all([r1, r2, r3].map((r) => read(r.id)));
    const expected = [
      { contactIgsid: 'new', version: 0 },
      { contactIgsid: 'new', version: 0 },
      { contactIgsid: 'old', version: 0 },
    ];

    await inTx((tx) => rekeyRunsContact(tx, [r1.id, r2.id], 'new'));
    expect(await records()).toMatchObject(expected);

    await inTx((tx) => rekeyRunsContact(tx, [], 'x'));
    expect(await records()).toMatchObject(expected);
  });

  it('rekeyRunsContact rejects a list naming a missing run and writes nothing', async () => {
    const r1 = await insert({ contactIgsid: 'old' });

    expect(
      await errorOf(
        inTx((tx) => rekeyRunsContact(tx, [r1.id, r1.id, randomUUID()], 'new')),
        Error,
      ),
    ).toMatch(/rekeyRunsContact: updated 1 of 2 runs/);
    expect(await read(r1.id)).toMatchObject({ contactIgsid: 'old' });
  });
});

describe(`${ADR_0008_ROW_7}`, () => {
  resetBeforeEach();

  // Same created_at, ids reversed against insert order, so only the id tiebreak can order them.
  const R_A = '00000000-0000-4000-8000-000000000002';
  const R_B = '00000000-0000-4000-8000-000000000001';

  // Three live V1 runs before T2, plus one live run at exactly T2, one ended run and one V2 run.
  async function seedLiveRuns(): Promise<{ oldestId: string; cutoffSeq: string }> {
    await insert({ id: R_A, now: T1 });
    await insert({ id: R_B, now: T1 });
    const oldest = await insert({ now: T0 });
    const cutoff = await tdb.sql
      .selectFrom('runs')
      .select('creation_seq')
      .where('id', '=', oldest.id)
      .executeTakeFirstOrThrow();
    await insert({ now: T2 });
    const ended = await insert({ now: T0 });
    await inTx((tx) =>
      endRun(tx, {
        id: ended.id,
        expectedVersion: 0,
        status: 'ended',
        endReason: 'completed',
        now: T1,
      }),
    );
    await insert({ automationVersionId: V2, now: T0 });
    return { oldestId: oldest.id, cutoffSeq: cutoff.creation_seq };
  }

  it('listLiveRunsOfVersion returns active runs through the sequence cutoff in (created_at, id) order', async () => {
    const { oldestId, cutoffSeq } = await seedLiveRuns();
    const list = async (limit: number) =>
      (
        await inTx((tx) => listLiveRunsOfVersion(tx, { automationVersionId: V1, cutoffSeq, limit }))
      ).map((r) => r.id);

    expect(await list(10)).toEqual([oldestId, R_B, R_A]);
    expect(await list(2)).toEqual([oldestId, R_B]);
    expect(await errorOf(list(0), RangeError)).toMatch(/listLiveRunsOfVersion: limit.*: 0$/);
  });

  it('countLiveRunsOfVersion counts with the same predicate', async () => {
    const { cutoffSeq } = await seedLiveRuns();

    const n = await inTx((tx) =>
      countLiveRunsOfVersion(tx, { automationVersionId: V1, cutoffSeq }),
    );

    expect(n).toBe(3);
  });

  it('EXPLAIN of the listLiveRunsOfVersion query uses runs_active_version_creation_seq_idx with many non-active runs', async () => {
    await sql`
      INSERT INTO runs (id, automation_id, automation_version_id, platform, account_id, trigger_comment_id,
                        post_id, contact_igsid, trigger_author_id, trigger_comment_at, trigger_key,
                        cursor, cursor_seq, version, status, end_reason, ended_at, created_at)
      SELECT gen_random_uuid(), ${A}::uuid, ${V1}::uuid, 'instagram', 'acc-1', 'c', 'p', 'u', 'u',
             timestamptz '2026-01-01T00:00:00Z', 'bulk-' || g, 0, 1, 1, 'ended', 'completed',
             timestamptz '2026-01-02T00:00:00Z', timestamptz '2026-01-01T00:00:00Z' + g * interval '1 second'
      FROM generate_series(1, 5000) AS g
    `.execute(tdb.sql);
    for (let i = 0; i < 3; i++) await insert({ now: T1 });
    await sql`ANALYZE runs`.execute(tdb.sql);

    // An idle-in-transaction backend's pg_stat_activity.query is the last statement it ran.
    const query = await withTx(tdb.db, async (tx) => {
      const {
        rows: [me],
      } = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
      if (me === undefined) throw new Error('pg_backend_pid returned no row');
      const live = await listLiveRunsOfVersion(tx, {
        automationVersionId: V1,
        cutoffSeq: '9223372036854775807',
        limit: 100,
      });
      expect(live).toHaveLength(3);
      const {
        rows: [activity],
      } = await sql<{ query: string }>`
        SELECT query FROM pg_stat_activity WHERE pid = ${me.pid}
      `.execute(tdb.sql);
      if (activity === undefined) throw new Error(`no pg_stat_activity row for pid ${me.pid}`);
      return activity.query;
    });
    expect(query).toMatch(/order by/i);

    const { rows } = await sql
      .raw<{ 'QUERY PLAN': unknown }>(`EXPLAIN (GENERIC_PLAN, FORMAT JSON) ${query}`)
      .execute(tdb.sql);
    const nodes = planNodes(rootPlan(rows[0]?.['QUERY PLAN']));

    expect(nodes.some((n) => n.indexName === 'runs_active_version_creation_seq_idx')).toBe(true);
    expect(nodes.filter((n) => n.nodeType === 'Seq Scan' && n.relation === 'runs')).toEqual([]);
  });
});

type PlanNode = { nodeType: unknown; indexName: unknown; relation: unknown };

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function rootPlan(explain: unknown): unknown {
  if (!Array.isArray(explain))
    throw new TypeError(`EXPLAIN JSON is not an array: ${String(explain)}`);
  const first: unknown = explain[0];
  if (!isRecord(first)) throw new TypeError('EXPLAIN JSON has no top-level object');
  return first['Plan'];
}

function planNodes(node: unknown): PlanNode[] {
  if (!isRecord(node)) return [];
  const children: unknown = node['Plans'];
  const childNodes = Array.isArray(children) ? children.flatMap((c: unknown) => planNodes(c)) : [];
  return [
    {
      nodeType: node['Node Type'],
      indexName: node['Index Name'],
      relation: node['Relation Name'],
    },
    ...childNodes,
  ];
}
