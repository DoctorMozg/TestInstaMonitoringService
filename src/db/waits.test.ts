import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation, publishVersion } from './automations.ts';
import { pgErrorCode, sqlOf, withTx, type Tx } from './connection.ts';
import type { PromptKind, RunEndReason, RunStatus, WaitEndReason } from './enums.ts';
import { lockUserKey, type UserKey } from './locks.ts';
import {
  closeWaitCas,
  countQueued,
  countUnsentPromptsOlderThan,
  findOpenWait,
  getWait,
  incrementInvalid,
  insertWait,
  listOpenWaitsForRunsOfVersion,
  listQueuedOldestFirst,
  listWaitsForRun,
  openQueuedWait,
  rekeyWaits,
  setPromptSent,
  type WaitRecord,
} from './waits.ts';

const ADR_0002_ONE_OPEN =
  'ADR-0002: "A partial unique index on `(platform, account_id, contact_igsid) WHERE status = \'open\'` enforces one open wait per user"';
const ADR_0002_CLOSED = 'ADR-0002: "Routers and jobs that meet an already closed wait do nothing"';
const ADR_0002_PROMOTION =
  'ADR-0002: "the closer promotes the oldest live `queued` wait of the user\'s resolved key, skipping waits of `cancelled` runs"';
const ADR_0008_ROW_7_FOLLOW_ON =
  'ADR-0008 follow-on, row 7: "`EXPLAIN` on the `cancel_runs` scan and the promotion query use their partial indexes"';
const ADR_0002_REBIND =
  'ADR-0002: "it re-keys every `open` or `queued` wait of the old key in that account, and their runs"';
const ADR_0008_ROW_7_RUN_ID =
  'ADR-0008 row 7: "`waits (run_id)` for the closer, `cancel_runs` and the runs view"';
const ADR_0002_PROMPT_LAG =
  'ADR-0002: "Metric `prompt_send_lag` fires on `prompt_sent_at IS NULL AND opened_at` older than 1 h"';
const ADR_0002_LOCK =
  'ADR-0002: "The per-user advisory lock `pg_advisory_xact_lock(hash(platform, account, key))` is taken on the resolved key"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:01:00.000Z');
const T2 = new Date('2026-01-01T00:02:00.000Z');
const T3 = new Date('2026-01-01T00:03:00.000Z');
const MINUTE_MS = 60_000;
const HOUR_MS = 3_600_000;
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const KEY: UserKey = { platform: 'instagram', accountId: ACCT_A, igsid: 'u-1' };
const OTHER_USER: UserKey = { ...KEY, igsid: 'u-2' };
const OTHER_ACCOUNT: UserKey = { ...KEY, accountId: ACCT_B };
const TIE_LO = '00000000-0000-4000-8000-000000000001';
const TIE_HI = '00000000-0000-4000-8000-000000000002';
const DEF1 = { steps: [{ id: 's1', type: 'collect_input' }] };
const END_REASON_BY_STATUS: Record<RunStatus, RunEndReason | null> = {
  active: null,
  ended: 'completed',
  failed: 'send_failed',
  cancelled: 'cancelled',
};

let tdb: TestDatabase;
let automationId: string;
let versionId: string;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
  const fx = await inTx((tx) =>
    createAutomation(tx, {
      id: randomUUID(),
      accountId: ACCT_A,
      name: 'Pricing',
      versionId: randomUUID(),
      definition: DEF1,
      now: T0,
    }),
  );
  automationId = fx.automation.id;
  versionId = fx.version.id;
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

async function seedRun(
  opts: { status?: RunStatus; triggerCommentAt?: Date; versionId?: string } = {},
): Promise<string> {
  const id = randomUUID();
  const status = opts.status ?? 'active';
  await tdb.sql
    .insertInto('runs')
    .values({
      id,
      automation_id: automationId,
      automation_version_id: opts.versionId ?? versionId,
      platform: 'instagram',
      account_id: ACCT_A,
      trigger_comment_id: `c-${id}`,
      post_id: 'p-1',
      contact_igsid: 'u-1',
      trigger_author_id: 'u-1',
      trigger_comment_at: opts.triggerCommentAt ?? T0,
      trigger_key: `ig:comment:${id}`,
      cursor: 0,
      cursor_seq: 0,
      version: 0,
      status,
      end_reason: END_REASON_BY_STATUS[status],
      ended_at: status === 'active' ? null : T0,
      created_at: T0,
    })
    .execute();
  return id;
}

type AddWait = {
  runId: string;
  key?: UserKey;
  status?: 'open' | 'queued' | 'expired';
  endReason?: 'queue_full';
  now?: Date;
  id?: string;
  stepId?: string;
  promptKind?: PromptKind;
};

function insertIn(tx: Tx, opts: AddWait): Promise<WaitRecord> {
  return insertWait(tx, {
    id: opts.id ?? randomUUID(),
    runId: opts.runId,
    stepId: opts.stepId ?? 's1',
    key: opts.key ?? KEY,
    promptKind: opts.promptKind ?? 'dm',
    status: opts.status ?? 'open',
    now: opts.now ?? T0,
    ...(opts.endReason === undefined ? {} : { endReason: opts.endReason }),
  });
}

function addWait(opts: AddWait): Promise<WaitRecord> {
  return inTx((tx) => insertIn(tx, opts));
}

function read(id: string): Promise<WaitRecord | null> {
  return inTx((tx) => getWait(tx, id));
}

type CloseTo = 'satisfied' | 'timed_out' | 'cancelled' | 'expired';

function close(
  id: string,
  from: Array<'open' | 'queued'>,
  to: CloseTo,
  endReason: WaitEndReason,
): Promise<WaitRecord | null> {
  return inTx((tx) => closeWaitCas(tx, { id, from, to, endReason }));
}

async function rejectionOf(p: Promise<unknown>): Promise<unknown> {
  try {
    await p;
  } catch (err) {
    return err;
  }
  throw new Error('expected a rejection');
}

async function backendPid(tx: Tx): Promise<number> {
  const { rows } = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
  return required(rows[0], 'a backend pid row').pid;
}

type Started<T> = { pid: Promise<number>; done: Promise<T>; isSettled(): boolean };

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

type Held<T> = Started<T> & { ready: Promise<T>; release(): void };

// Runs work, then keeps the transaction (and its locks) open until release().
function holdTx<T>(work: (tx: Tx) => Promise<T>): Held<T> {
  const ready = Promise.withResolvers<T>();
  const gate = Promise.withResolvers<undefined>();
  const started = startTx(async (tx) => {
    const value = await work(tx);
    ready.resolve(value);
    await gate.promise;
    return value;
  });
  void started.done.catch((err: unknown) => {
    ready.reject(err);
  });
  return { ...started, ready: ready.promise, release: () => gate.resolve(undefined) };
}

describe(`${ADR_0002_ONE_OPEN}`, () => {
  it('insertWait stamps opened_at for open and queued_at for queued and expired, with invalid_count 0', async () => {
    const r1 = await seedRun();
    const r2 = await seedRun();
    const r3 = await seedRun();

    const open = await addWait({ runId: r1, status: 'open', now: T0 });
    const queued = await addWait({ runId: r2, status: 'queued', now: T1 });
    const expired = await addWait({
      runId: r3,
      status: 'expired',
      endReason: 'queue_full',
      now: T2,
    });

    expect(open).toEqual({
      id: open.id,
      runId: r1,
      stepId: 's1',
      platform: 'instagram',
      accountId: ACCT_A,
      contactIgsid: 'u-1',
      promptKind: 'dm',
      status: 'open',
      queuedAt: null,
      openedAt: T0,
      promptSentAt: null,
      timeoutAt: null,
      invalidCount: 0,
      endReason: null,
    });
    expect(queued).toMatchObject({
      runId: r2,
      status: 'queued',
      queuedAt: T1,
      openedAt: null,
      invalidCount: 0,
      endReason: null,
    });
    expect(expired).toMatchObject({
      runId: r3,
      status: 'expired',
      queuedAt: T2,
      openedAt: null,
      invalidCount: 0,
      endReason: 'queue_full',
    });

    expect(await read(open.id)).toEqual(open);
    expect(await read(randomUUID())).toBeNull();
    expect(await inTx((tx) => findOpenWait(tx, KEY))).toEqual(open);
    expect(await inTx((tx) => findOpenWait(tx, OTHER_USER))).toBeNull();
    expect(await inTx((tx) => countQueued(tx, KEY))).toBe(1);
    expect(await inTx((tx) => countQueued(tx, OTHER_ACCOUNT))).toBe(0);
  });

  it('a second open wait for the same key violates the partial unique index', async () => {
    const r1 = await seedRun();
    const r2 = await seedRun();
    await addWait({ runId: r1, status: 'open' });

    const err = await rejectionOf(addWait({ runId: r2, status: 'open' }));

    expect(pgErrorCode(err)).toBe('23505');
    expect(err).toMatchObject({ constraint: 'waits_one_open_per_contact_key' });
    await expect(addWait({ runId: r2, key: OTHER_USER, status: 'open' })).resolves.toMatchObject({
      status: 'open',
    });
    await expect(addWait({ runId: r2, key: OTHER_ACCOUNT, status: 'open' })).resolves.toMatchObject(
      { status: 'open' },
    );
    await expect(addWait({ runId: r2, key: KEY, status: 'queued' })).resolves.toMatchObject({
      status: 'queued',
    });
  });

  const BAD_INSERTS: Array<[string, Omit<AddWait, 'runId'>]> = [
    ['an expired wait without endReason', { status: 'expired' }],
    ['an open wait with endReason queue_full', { status: 'open', endReason: 'queue_full' }],
    ['a queued wait with endReason queue_full', { status: 'queued', endReason: 'queue_full' }],
    ['an invalid now', { now: new Date(Number.NaN) }],
  ];

  it.each(BAD_INSERTS)('insertWait rejects %s', async (_label, bad) => {
    const runId = await seedRun();

    const rejected = addWait({ runId, ...bad });

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow('insertWait');
    expect(await inTx((tx) => listWaitsForRun(tx, runId))).toEqual([]);
  });

  it('findOpenWait plans an index scan on waits_one_open_per_contact_key', async () => {
    const seeded = await seedPlannerWaits(await seedRun());

    const { result, query } = await lastStatementOf((tx) => findOpenWait(tx, KEY));
    const nodes = await genericPlanNodes(query);

    expect(result?.id).toBe(seeded.openId);
    expect(query).toMatch(/^select \* from "waits"/i);
    expect(indexNames(nodes)).toContain('waits_one_open_per_contact_key');
    expect(seqScansOnWaits(nodes)).toEqual([]);
  });
});

describe(`${ADR_0002_CLOSED}`, () => {
  it('closeWaitCas closes a wait once and returns null for a closed or unknown wait', async () => {
    const w = await addWait({ runId: await seedRun(), status: 'open' });

    const closed = await close(w.id, ['open'], 'satisfied', 'answered');
    expect(closed).toEqual({ ...w, status: 'satisfied', endReason: 'answered' });
    expect(await close(w.id, ['open'], 'satisfied', 'answered')).toBeNull();
    expect(await close(w.id, ['open', 'queued'], 'timed_out', 'timed_out')).toBeNull();
    expect(await read(w.id)).toMatchObject({ status: 'satisfied', endReason: 'answered' });
    expect(await close(randomUUID(), ['open'], 'satisfied', 'answered')).toBeNull();

    const q = await addWait({ runId: await seedRun(), status: 'queued' });
    expect(await close(q.id, ['open'], 'cancelled', 'cancelled')).toBeNull();
    expect(await read(q.id)).toMatchObject({ status: 'queued', endReason: null });
    expect(await close(q.id, ['queued'], 'cancelled', 'cancelled')).toMatchObject({
      id: q.id,
      status: 'cancelled',
      endReason: 'cancelled',
    });
  });

  it('closeWaitCas rejects an empty from list', async () => {
    const w = await addWait({ runId: await seedRun(), status: 'open' });

    const rejected = close(w.id, [], 'satisfied', 'answered');

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow('closeWaitCas');
    expect(await read(w.id)).toEqual(w);
  });

  // string[] so the cast below is a plain downcast; prototype keys and a non-close status reach the lookup.
  const UNKNOWN_CLOSE_STATUSES: string[] = ['toString', 'constructor', 'open'];

  it.each(UNKNOWN_CLOSE_STATUSES)('closeWaitCas rejects an unknown to=%s naming it', async (to) => {
    const w = await addWait({ runId: await seedRun(), status: 'open' });

    const rejected = close(w.id, ['open'], to as CloseTo, 'answered');

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow(`closeWaitCas: unknown close status: ${to}`);
    expect(await read(w.id)).toEqual(w);
  });

  const MISMATCHED_CLOSES: Array<[CloseTo, WaitEndReason]> = [
    ['satisfied', 'queue_full'],
    ['timed_out', 'answered'],
    ['cancelled', 'timed_out'],
    ['expired', 'answered'],
  ];

  it.each(MISMATCHED_CLOSES)(
    'closeWaitCas rejects to=%s with endReason %s',
    async (to, endReason) => {
      const w = await addWait({ runId: await seedRun(), status: 'open' });

      const rejected = close(w.id, ['open'], to, endReason);

      await expect(rejected).rejects.toBeInstanceOf(RangeError);
      await expect(rejected).rejects.toThrow('closeWaitCas');
      expect(await read(w.id)).toMatchObject({ status: 'open', endReason: null });
    },
  );

  const EXPIRED_END_REASONS: WaitEndReason[] = [
    'queue_full',
    'window_guard',
    'invalid_exhausted',
    'send_failed',
    'window_closed',
    'policy_migration',
  ];

  it('closeWaitCas accepts every end reason the expired state allows', async () => {
    for (const endReason of EXPIRED_END_REASONS) {
      const key: UserKey = { ...KEY, igsid: `u-${endReason}` };
      const w = await addWait({ runId: await seedRun(), key, status: 'open' });

      const closed = await close(w.id, ['open'], 'expired', endReason);

      expect(closed).toEqual({ ...w, status: 'expired', endReason });
    }
  });

  it('setPromptSent records the first send of an open wait only', async () => {
    const w = await addWait({ runId: await seedRun(), status: 'open' });
    const timeoutAt = new Date(T1.getTime() + 72 * HOUR_MS);

    const sent = await inTx((tx) => setPromptSent(tx, { id: w.id, promptSentAt: T1, timeoutAt }));
    expect(sent).toEqual({ ...w, promptSentAt: T1, timeoutAt });

    const again = await inTx((tx) =>
      setPromptSent(tx, {
        id: w.id,
        promptSentAt: T2,
        timeoutAt: new Date(T2.getTime() + 72 * HOUR_MS),
      }),
    );
    expect(again).toBeNull();
    expect(await read(w.id)).toMatchObject({ promptSentAt: T1, timeoutAt });

    const q = await addWait({ runId: await seedRun(), status: 'queued' });
    expect(
      await inTx((tx) => setPromptSent(tx, { id: q.id, promptSentAt: T1, timeoutAt })),
    ).toBeNull();
    expect(await read(q.id)).toMatchObject({ promptSentAt: null, timeoutAt: null });
  });

  it('incrementInvalid counts on an open wait and returns null otherwise', async () => {
    const w = await addWait({ runId: await seedRun(), status: 'open' });

    expect(await inTx((tx) => incrementInvalid(tx, w.id))).toBe(1);
    expect(await inTx((tx) => incrementInvalid(tx, w.id))).toBe(2);
    expect((await read(w.id))?.invalidCount).toBe(2);

    await close(w.id, ['open'], 'timed_out', 'timed_out');
    expect(await inTx((tx) => incrementInvalid(tx, w.id))).toBeNull();
    expect((await read(w.id))?.invalidCount).toBe(2);

    const q = await addWait({ runId: await seedRun(), status: 'queued' });
    expect(await inTx((tx) => incrementInvalid(tx, q.id))).toBeNull();
    expect((await read(q.id))?.invalidCount).toBe(0);
    expect(await inTx((tx) => incrementInvalid(tx, randomUUID()))).toBeNull();
  });
});

describe(`${ADR_0002_PROMOTION}`, () => {
  it('openQueuedWait opens only a queued wait and keeps queued_at', async () => {
    const q = await addWait({ runId: await seedRun(), status: 'queued', now: T0 });

    const opened = await inTx((tx) => openQueuedWait(tx, { id: q.id, now: T1 }));
    expect(opened).toEqual({ ...q, status: 'open', openedAt: T1, queuedAt: T0 });
    expect(await inTx((tx) => openQueuedWait(tx, { id: q.id, now: T2 }))).toBeNull();
    expect(await read(q.id)).toMatchObject({ status: 'open', openedAt: T1 });

    const expired = await addWait({
      runId: await seedRun(),
      status: 'expired',
      endReason: 'queue_full',
    });
    expect(await inTx((tx) => openQueuedWait(tx, { id: expired.id, now: T2 }))).toBeNull();
    expect(await read(expired.id)).toMatchObject({ status: 'expired', openedAt: null });

    const q2 = await addWait({ runId: await seedRun(), status: 'queued', now: T1 });
    const err = await rejectionOf(inTx((tx) => openQueuedWait(tx, { id: q2.id, now: T2 })));
    expect(pgErrorCode(err)).toBe('23505');
    expect(await read(q2.id)).toMatchObject({ status: 'queued', openedAt: null });
  });

  it("listQueuedOldestFirst returns the key's queued waits oldest first with run status and trigger_comment_at", async () => {
    const TC_A = new Date(T0.getTime() + 10 * MINUTE_MS);
    const TC_B = new Date(T0.getTime() + 20 * MINUTE_MS);
    const TC_C = new Date(T0.getTime() + 30 * MINUTE_MS);
    const rA = await seedRun({ triggerCommentAt: TC_A });
    const rB = await seedRun({ status: 'cancelled', triggerCommentAt: TC_B });
    const rC = await seedRun({ triggerCommentAt: TC_C });
    const filler = await seedRun();

    const qA = await addWait({ runId: rA, status: 'queued', now: T2 });
    const qB = await addWait({ runId: rB, status: 'queued', now: T0 });
    const qC = await addWait({ runId: rC, status: 'queued', now: T1 });
    // Inserted HI first so only the id tiebreak can put LO ahead.
    const tieHi = await addWait({ id: TIE_HI, runId: filler, status: 'queued', now: T3 });
    const tieLo = await addWait({ id: TIE_LO, runId: filler, status: 'queued', now: T3 });
    await addWait({ runId: filler, status: 'open', now: T0 });
    await addWait({ runId: filler, status: 'expired', endReason: 'queue_full', now: T0 });
    await addWait({ runId: filler, key: OTHER_USER, status: 'queued', now: T0 });
    await addWait({ runId: filler, key: OTHER_ACCOUNT, status: 'queued', now: T0 });

    const listed = await inTx((tx) => listQueuedOldestFirst(tx, KEY));

    const expected = [qB, qC, qA, tieLo, tieHi];
    expect(listed.map((w) => w.id)).toEqual(expected.map((w) => w.id));
    expect(listed.map((w) => w.runStatus)).toEqual([
      'cancelled',
      'active',
      'active',
      'active',
      'active',
    ]);
    expect(listed.map((w) => w.triggerCommentAt)).toEqual([TC_B, TC_C, TC_A, T0, T0]);
    listed.forEach((w, i) => {
      expect(w).toMatchObject(required(expected[i], `expected wait ${String(i)}`));
    });
  });
});

describe(`${ADR_0008_ROW_7_FOLLOW_ON}`, () => {
  it('the promotion query plans an index scan on waits_queued_idx', async () => {
    const seeded = await seedPlannerWaits(await seedRun());

    const { result, query } = await lastStatementOf((tx) => listQueuedOldestFirst(tx, KEY));
    const nodes = await genericPlanNodes(query);

    expect(result.map((w) => w.id)).toEqual(seeded.queuedIds);
    expect(query).toMatch(/inner join "runs"/i);
    expect(query).toMatch(/order by/i);
    expect(indexNames(nodes)).toContain('waits_queued_idx');
    // The single-row runs table may seq scan; only waits must not.
    expect(seqScansOnWaits(nodes)).toEqual([]);
  });

  it('countQueued plans an index scan on waits_queued_idx', async () => {
    await seedPlannerWaits(await seedRun());

    const { result, query } = await lastStatementOf((tx) => countQueued(tx, KEY));
    const nodes = await genericPlanNodes(query);

    expect(result).toBe(3);
    expect(query).toMatch(/count\(\*\)/i);
    expect(indexNames(nodes)).toContain('waits_queued_idx');
    expect(seqScansOnWaits(nodes)).toEqual([]);
  });
});

describe(`${ADR_0002_REBIND}`, () => {
  it("rekeyWaits moves the old key's open and queued waits only and returns their runs", async () => {
    const [r1, r2, r3, r4, r5] = [
      await seedRun(),
      await seedRun(),
      await seedRun(),
      await seedRun(),
      await seedRun(),
    ];
    // S is opened and closed first, since KEY may hold only one open wait at a time.
    const s = await addWait({ runId: r3, status: 'open' });
    await close(s.id, ['open'], 'satisfied', 'answered');
    const o = await addWait({ runId: r1, status: 'open' });
    const q = await addWait({ runId: r2, status: 'queued' });
    const e = await addWait({ runId: r4, status: 'expired', endReason: 'queue_full' });
    const x = await addWait({ runId: r5, key: OTHER_ACCOUNT, status: 'open' });
    const rekey = (): Promise<Array<{ id: string; runId: string }>> =>
      inTx((tx) =>
        rekeyWaits(tx, {
          platform: 'instagram',
          accountId: ACCT_A,
          oldIgsid: 'u-1',
          newIgsid: 'u-9',
        }),
      );
    const byId = (a: { id: string }, b: { id: string }): number => (a.id < b.id ? -1 : 1);

    const moved = await rekey();

    expect(moved.toSorted(byId)).toEqual(
      [
        { id: o.id, runId: r1 },
        { id: q.id, runId: r2 },
      ].toSorted(byId),
    );
    const newKey: UserKey = { ...KEY, igsid: 'u-9' };
    expect((await inTx((tx) => findOpenWait(tx, newKey)))?.id).toBe(o.id);
    expect(await inTx((tx) => countQueued(tx, newKey))).toBe(1);
    expect(await inTx((tx) => countQueued(tx, KEY))).toBe(0);
    expect(await inTx((tx) => findOpenWait(tx, KEY))).toBeNull();
    expect((await read(s.id))?.contactIgsid).toBe('u-1');
    expect((await read(e.id))?.contactIgsid).toBe('u-1');
    expect((await inTx((tx) => findOpenWait(tx, OTHER_ACCOUNT)))?.id).toBe(x.id);
    expect((await read(x.id))?.contactIgsid).toBe('u-1');

    expect(await rekey()).toEqual([]);
  });

  it('rekeyWaits onto a key that already holds an open wait violates the partial unique index', async () => {
    const onOld = await addWait({ runId: await seedRun(), status: 'open' });
    await addWait({ runId: await seedRun(), key: OTHER_USER, status: 'open' });

    const err = await rejectionOf(
      inTx((tx) =>
        rekeyWaits(tx, {
          platform: 'instagram',
          accountId: ACCT_A,
          oldIgsid: 'u-1',
          newIgsid: 'u-2',
        }),
      ),
    );

    expect(pgErrorCode(err)).toBe('23505');
    expect((await read(onOld.id))?.contactIgsid).toBe('u-1');
  });

  it('rekeyWaits plans index scans on both waits partial indexes', async () => {
    await seedPlannerWaits(await seedRun());

    const { result, query } = await lastStatementOf((tx) =>
      rekeyWaits(tx, {
        platform: 'instagram',
        accountId: ACCT_A,
        oldIgsid: 'u-1',
        newIgsid: 'u-9',
      }),
    );
    const nodes = await genericPlanNodes(query);

    expect(result).toHaveLength(4);
    expect(query).toMatch(/^update "waits"/i);
    expect(indexNames(nodes)).toContain('waits_one_open_per_contact_key');
    expect(indexNames(nodes)).toContain('waits_queued_idx');
    expect(seqScansOnWaits(nodes)).toEqual([]);
  });
});

describe(`${ADR_0008_ROW_7_RUN_ID}`, () => {
  it("listWaitsForRun returns the run's waits in creation order", async () => {
    const r1 = await seedRun();
    const r2 = await seedRun();
    // The later wait goes in first so heap order cannot pass for creation order.
    const s2 = await addWait({ runId: r1, stepId: 's2', status: 'queued', now: T1 });
    const s1 = await addWait({ runId: r1, stepId: 's1', status: 'open', now: T0 });
    await close(s1.id, ['open'], 'satisfied', 'answered');
    await addWait({ runId: r2, key: OTHER_USER, status: 'open', now: T0 });

    const listed = await inTx((tx) => listWaitsForRun(tx, r1));

    expect(listed.map((w) => w.id)).toEqual([s1.id, s2.id]);
    expect(listed.map((w) => w.status)).toEqual(['satisfied', 'queued']);
    expect(await inTx((tx) => listWaitsForRun(tx, randomUUID()))).toEqual([]);
  });

  it('listOpenWaitsForRunsOfVersion returns open waits of the listed runs pinned to that version', async () => {
    const v2 = required(
      await inTx((tx) =>
        publishVersion(tx, {
          automationId,
          accountId: ACCT_A,
          versionId: randomUUID(),
          definition: DEF1,
          now: T1,
        }),
      ),
      'version 2',
    );
    const r1 = await seedRun();
    const r2 = await seedRun();
    const r3 = await seedRun();
    const r4 = await seedRun({ versionId: v2.id });
    const r1Open = await addWait({ runId: r1, status: 'open', now: T1 });
    const r2Open = await addWait({ runId: r2, key: OTHER_USER, status: 'open', now: T0 });
    await addWait({ runId: r2, status: 'queued', now: T0 });
    await addWait({ runId: r3, key: { ...KEY, igsid: 'u-3' }, status: 'open', now: T0 });
    await addWait({ runId: r4, key: { ...KEY, igsid: 'u-4' }, status: 'open', now: T0 });

    const listed = await inTx((tx) =>
      listOpenWaitsForRunsOfVersion(tx, { automationVersionId: versionId, runIds: [r1, r2, r4] }),
    );

    expect(listed).toEqual([r2Open, r1Open]);
    expect(
      await inTx((tx) =>
        listOpenWaitsForRunsOfVersion(tx, { automationVersionId: versionId, runIds: [] }),
      ),
    ).toEqual([]);
  });
});

describe(`${ADR_0002_PROMPT_LAG}`, () => {
  it('countUnsentPromptsOlderThan counts open unsent waits opened strictly before the cutoff', async () => {
    const CUTOFF = new Date(T0.getTime() + HOUR_MS);
    const runId = await seedRun();
    const at = (igsid: string): UserKey => ({ ...KEY, igsid });

    await addWait({ runId, key: at('u-1'), status: 'open', now: new Date(CUTOFF.getTime() - 1) });
    await addWait({ runId, key: at('u-2'), status: 'open', now: CUTOFF });
    const sent = await addWait({ runId, key: at('u-3'), status: 'open', now: T0 });
    await inTx((tx) =>
      setPromptSent(tx, {
        id: sent.id,
        promptSentAt: T0,
        timeoutAt: new Date(T0.getTime() + 72 * HOUR_MS),
      }),
    );
    const timedOut = await addWait({ runId, key: at('u-4'), status: 'open', now: T0 });
    await close(timedOut.id, ['open'], 'timed_out', 'timed_out');
    await addWait({ runId, key: at('u-5'), status: 'queued', now: T0 });
    await addWait({ runId, key: OTHER_ACCOUNT, status: 'open', now: T0 });

    expect(await inTx((tx) => countUnsentPromptsOlderThan(tx, CUTOFF))).toBe(2);
  });

  it('countUnsentPromptsOlderThan rejects an invalid cutoff', async () => {
    const rejected = inTx((tx) => countUnsentPromptsOlderThan(tx, new Date(Number.NaN)));

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow('countUnsentPromptsOlderThan');
  });

  it('countUnsentPromptsOlderThan sends the open status as a literal', async () => {
    const { result, query } = await lastStatementOf((tx) => countUnsentPromptsOlderThan(tx, T1));

    expect(result).toBe(0);
    expect(query).toContain(`"status" = 'open'`);
  });
});

describe(`${ADR_0002_LOCK}`, () => {
  it('lockUserKey blocks a second transaction on the same key until the first commits', async () => {
    const a = holdTx((tx) => lockUserKey(tx, KEY));
    let b: Started<void> | undefined;
    try {
      await a.ready;
      const aPid = await a.pid;
      b = startTx((tx) => lockUserKey(tx, KEY));

      expect(await blockersOf(b)).toEqual([aPid]);
      expect(b.isSettled()).toBe(false);

      a.release();
      await expect(b.done).resolves.toBeUndefined();
    } finally {
      a.release();
      await Promise.allSettled([a.done, b?.done]);
    }
  });

  it('lockUserKey does not block a transaction on another igsid or another account', async () => {
    const a = holdTx((tx) => lockUserKey(tx, KEY));
    try {
      await a.ready;

      await expect(startTx((tx) => lockUserKey(tx, OTHER_USER)).done).resolves.toBeUndefined();
      await expect(startTx((tx) => lockUserKey(tx, OTHER_ACCOUNT)).done).resolves.toBeUndefined();
      expect(a.isSettled()).toBe(false);
    } finally {
      a.release();
      await Promise.allSettled([a.done]);
    }
  });

  it('lockUserKey is re-entrant within one transaction and released at its commit', async () => {
    const a = holdTx(async (tx) => {
      await lockUserKey(tx, KEY);
      await lockUserKey(tx, KEY);
    });
    let b: Started<void> | undefined;
    try {
      await a.ready;
      const aPid = await a.pid;
      b = startTx((tx) => lockUserKey(tx, KEY));

      expect(await blockersOf(b)).toEqual([aPid]);

      a.release();
      await expect(b.done).resolves.toBeUndefined();
    } finally {
      a.release();
      await Promise.allSettled([a.done, b?.done]);
    }
  });
});

// 4000 rows outside both partial predicates plus 1000 queued and 1000 open on other keys, so the
// planner prefers the partial indexes for KEY on its own.
async function seedPlannerWaits(runId: string): Promise<{ openId: string; queuedIds: string[] }> {
  await sql`
    INSERT INTO waits (id, run_id, step_id, platform, account_id, contact_igsid, prompt_kind, status,
                       queued_at, opened_at, prompt_sent_at, timeout_at, invalid_count, end_reason)
    SELECT gen_random_uuid(), ${runId}::uuid, 's1', 'instagram', ${ACCT_A},
           CASE WHEN g <= 4000 THEN 'u-x-' || (g % 400) WHEN g <= 5000 THEN 'u-q-' || g ELSE 'u-o-' || g END,
           'dm',
           CASE WHEN g <= 4000 THEN 'expired' WHEN g <= 5000 THEN 'queued' ELSE 'open' END,
           CASE WHEN g <= 5000 THEN timestamptz '2026-01-01T00:00:00Z' + g * interval '1 second' END,
           CASE WHEN g > 5000 THEN timestamptz '2026-01-01T00:00:00Z' + g * interval '1 second' END,
           NULL, NULL, 0,
           CASE WHEN g <= 4000 THEN 'queue_full' END
    FROM generate_series(1, 6000) AS g
  `.execute(tdb.sql);
  const seeded = await inTx(async (tx) => {
    const queuedIds: string[] = [];
    for (let i = 0; i < 3; i++) {
      const q = await insertIn(tx, {
        runId,
        status: 'queued',
        now: new Date(T0.getTime() + i * MINUTE_MS),
      });
      queuedIds.push(q.id);
    }
    const open = await insertIn(tx, { runId, status: 'open' });
    return { openId: open.id, queuedIds };
  });
  await sql`ANALYZE waits`.execute(tdb.sql);
  await sql`ANALYZE runs`.execute(tdb.sql);
  return seeded;
}

// An idle-in-transaction backend's pg_stat_activity.query is the last statement it ran.
function lastStatementOf<TResult>(
  fn: (tx: Tx) => Promise<TResult>,
): Promise<{ result: TResult; query: string }> {
  return inTx(async (tx) => {
    const pid = await backendPid(tx);
    const result = await fn(tx);
    const {
      rows: [activity],
    } = await sql<{ query: string }>`
      SELECT query FROM pg_stat_activity WHERE pid = ${pid}
    `.execute(tdb.sql);
    if (activity === undefined) throw new Error(`no pg_stat_activity row for pid ${String(pid)}`);
    return { result, query: activity.query };
  });
}

async function genericPlanNodes(query: string): Promise<PlanNode[]> {
  const { rows } = await sql
    .raw<{ 'QUERY PLAN': unknown }>(`EXPLAIN (GENERIC_PLAN, FORMAT JSON) ${query}`)
    .execute(tdb.sql);
  return planNodes(rootPlan(rows[0]?.['QUERY PLAN']));
}

function seqScansOnWaits(nodes: PlanNode[]): PlanNode[] {
  return nodes.filter((n) => n.nodeType === 'Seq Scan' && n.relation === 'waits');
}

function indexNames(nodes: PlanNode[]): unknown[] {
  return nodes.map((n) => n.indexName);
}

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
