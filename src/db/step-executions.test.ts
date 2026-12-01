import { randomUUID } from 'node:crypto';
import type { Insertable } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { withTx, type Tx } from './connection.ts';
import {
  countUnknownForStep,
  earliestAttemptStart,
  earliestUnknownAttemptStart,
  finishAttempt,
  insertFailedGuard,
  insertInFlight,
  latestBySendKey,
  markInFlightUnknown,
  markUnknownSucceeded,
  type NewAttempt,
  type NewFailedGuard,
  type StepExecutionRecord,
} from './step-executions.ts';
import type { DB } from './types.ts';

const ADR_0005_FENCE =
  "ADR-0005: \"fenced by the job's `lease_token` (ADR-0001) and by `WHERE id = $id AND status = 'in_flight'`. Zero rows means a stale writer\"";
const ADR_0005_GUARD =
  'ADR-0005 Confirmation: "A window guard failure writes a `failed` attempt row with `expired` or `window_closed` and makes no Meta call."';
const ADR_0008_ROW_14 =
  'ADR-0008 row 14: "reads `WHERE send_key = <this job\'s dedupe_key> ORDER BY started_at DESC LIMIT 1`" ... "keeps counting by step, not by `send_key`"';
const ADR_0008_ROW_7_STEPS =
  'ADR-0008 row 7: "`step_executions (run_id, cursor_seq, started_at)` for the earliest prompt attempt (ADR-0002\'s timestamp rule)"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:05:00.000Z');
const T2 = new Date('2026-01-01T00:10:00.000Z');
const T3 = new Date('2026-01-01T00:15:00.000Z');
const A = randomUUID();
const V1 = randomUUID();
const R1 = randomUUID();
const R2 = randomUUID();

let tdb: TestDatabase;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

// Runs go in directly so this suite does not depend on runs.ts.
function runRow(id: string, triggerKey: string): Insertable<DB['runs']> {
  return {
    id,
    automation_id: A,
    automation_version_id: V1,
    platform: 'instagram',
    account_id: 'acc-1',
    trigger_comment_id: 'c1',
    trigger_parent_comment_id: null,
    post_id: 'p1',
    contact_igsid: 'igsid-1',
    trigger_author_id: 'u1',
    trigger_comment_at: T0,
    trigger_key: triggerKey,
    once_key: null,
    cursor: 0,
    cursor_seq: 0,
    version: 0,
    status: 'active',
    created_at: T0,
  };
}

function resetBeforeEach(): void {
  beforeEach(async () => {
    await tdb.reset();
    await tdb.sql.transaction().execute(async (trx) => {
      await trx
        .insertInto('automations')
        .values({ id: A, account_id: 'acc-1', name: 'a', current_version_id: V1, created_at: T0 })
        .execute();
      await trx
        .insertInto('automation_versions')
        .values({ id: V1, automation_id: A, version: 1, definition: {}, created_at: T0 })
        .execute();
      await trx
        .insertInto('runs')
        .values([runRow(R1, 'tk-R1'), runRow(R2, 'tk-R2')])
        .execute();
    });
  });
}

function attempt(over: Partial<NewAttempt> = {}): NewAttempt {
  return {
    id: randomUUID(),
    runId: R1,
    stepId: 's1',
    cursorSeq: 1,
    sendKey: 'prompt:w1',
    attempt: 1,
    channel: 'dm',
    renderedTextHash: 'h1',
    now: T0,
    ...over,
  };
}

function guard(over: Partial<NewFailedGuard> = {}): NewFailedGuard {
  return { ...attempt(), errorClass: 'window_closed', ...over };
}

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function latest(sendKey: string): Promise<StepExecutionRecord | null> {
  return inTx((tx) => latestBySendKey(tx, sendKey));
}

async function inFlight(over: Partial<NewAttempt> = {}): Promise<NewAttempt> {
  const a = attempt(over);
  await inTx((tx) => insertInFlight(tx, a));
  return a;
}

// Goes through the real write paths rather than raw SQL.
async function finished(
  over: Partial<NewAttempt>,
  status: 'succeeded' | 'unknown',
): Promise<NewAttempt> {
  const a = await inFlight(over);
  await inTx((tx) => finishAttempt(tx, { id: a.id, status, now: T1 }));
  return a;
}

async function rangeErrorOf(p: Promise<unknown>): Promise<string> {
  try {
    await p;
  } catch (err) {
    if (err instanceof RangeError) return err.message;
    throw err;
  }
  throw new Error('expected the promise to reject with a RangeError, but it resolved');
}

describe(`${ADR_0005_FENCE}`, () => {
  resetBeforeEach();

  it('insertInFlight records an in_flight attempt with started_at', async () => {
    const a = await inFlight();

    expect(await latest('prompt:w1')).toEqual({
      id: a.id,
      runId: R1,
      stepId: 's1',
      cursorSeq: 1,
      sendKey: 'prompt:w1',
      attempt: 1,
      channel: 'dm',
      status: 'in_flight',
      startedAt: T0,
      finishedAt: null,
      renderedTextHash: 'h1',
      externalId: null,
      externalIdKind: null,
      recipientIgsid: null,
      errorClass: null,
      errorCode: null,
    });
  });

  it('finishAttempt records a success on an in_flight row', async () => {
    const a = await inFlight();

    const ok = await inTx((tx) =>
      finishAttempt(tx, {
        id: a.id,
        status: 'succeeded',
        externalId: 'mid-1',
        externalIdKind: 'mid',
        recipientIgsid: 'igsid-9',
        now: T1,
      }),
    );

    expect(ok).toBe(true);
    expect(await latest('prompt:w1')).toMatchObject({
      status: 'succeeded',
      externalId: 'mid-1',
      externalIdKind: 'mid',
      recipientIgsid: 'igsid-9',
      finishedAt: T1,
      errorClass: null,
      errorCode: null,
    });
  });

  it('finishAttempt records a failure with its error class', async () => {
    const a = await inFlight();

    const ok = await inTx((tx) =>
      finishAttempt(tx, {
        id: a.id,
        status: 'failed',
        errorClass: 'permanent',
        errorCode: '100',
        now: T1,
      }),
    );

    expect(ok).toBe(true);
    expect(await latest('prompt:w1')).toMatchObject({
      status: 'failed',
      errorClass: 'permanent',
      errorCode: '100',
      externalId: null,
      finishedAt: T1,
    });
  });

  it('finishAttempt on a row that is no longer in_flight returns false and changes nothing', async () => {
    const a = await inFlight();
    await inTx((tx) =>
      finishAttempt(tx, {
        id: a.id,
        status: 'succeeded',
        externalId: 'mid-1',
        externalIdKind: 'mid',
        now: T1,
      }),
    );

    const stale = await inTx((tx) =>
      finishAttempt(tx, { id: a.id, status: 'failed', errorClass: 'permanent', now: T2 }),
    );
    const unknownId = await inTx((tx) =>
      finishAttempt(tx, { id: randomUUID(), status: 'succeeded', now: T2 }),
    );

    expect(stale).toBe(false);
    expect(unknownId).toBe(false);
    expect(await latest('prompt:w1')).toMatchObject({
      status: 'succeeded',
      finishedAt: T1,
      externalId: 'mid-1',
      errorClass: null,
    });
  });

  it('finishAttempt rejects status in_flight', async () => {
    const a = await inFlight();

    const message = await rangeErrorOf(
      inTx((tx) => finishAttempt(tx, { id: a.id, status: 'in_flight' as 'failed', now: T1 })),
    );

    expect(message).toMatch(/finishAttempt: status.*: in_flight$/);
    expect(await latest('prompt:w1')).toMatchObject({ status: 'in_flight', finishedAt: null });
  });

  it('markInFlightUnknown records an unknown outcome only from in_flight', async () => {
    const a = await inFlight();
    const done = await finished({ sendKey: 'prompt:w2' }, 'succeeded');

    const first = await inTx((tx) => markInFlightUnknown(tx, { id: a.id, now: T1 }));
    const second = await inTx((tx) => markInFlightUnknown(tx, { id: a.id, now: T2 }));
    const onSucceeded = await inTx((tx) => markInFlightUnknown(tx, { id: done.id, now: T2 }));

    expect([first, second, onSucceeded]).toEqual([true, false, false]);
    expect(await latest('prompt:w1')).toMatchObject({ status: 'unknown', finishedAt: T1 });
    expect(await latest('prompt:w2')).toMatchObject({ status: 'succeeded', finishedAt: T1 });
  });

  it('markUnknownSucceeded promotes only an unknown attempt and keeps its error evidence', async () => {
    const a = await inFlight();
    const pending = await inFlight({ sendKey: 'prompt:w2' });
    await inTx((tx) =>
      finishAttempt(tx, {
        id: a.id,
        status: 'unknown',
        errorClass: 'ambiguous',
        errorCode: '1',
        now: T1,
      }),
    );

    const promoted = await inTx((tx) =>
      markUnknownSucceeded(tx, { id: a.id, externalId: 'mid-7', externalIdKind: 'mid', now: T2 }),
    );
    const onInFlight = await inTx((tx) =>
      markUnknownSucceeded(tx, {
        id: pending.id,
        externalId: 'mid-8',
        externalIdKind: 'mid',
        now: T2,
      }),
    );

    expect(promoted).toBe(true);
    expect(await latest('prompt:w1')).toMatchObject({
      status: 'succeeded',
      externalId: 'mid-7',
      externalIdKind: 'mid',
      finishedAt: T2,
      errorClass: 'ambiguous',
      errorCode: '1',
    });
    expect(onInFlight).toBe(false);
    expect(await latest('prompt:w2')).toMatchObject({ status: 'in_flight', externalId: null });
  });
});

describe(`${ADR_0005_GUARD}`, () => {
  resetBeforeEach();

  it.each(['window_closed', 'expired'] as const)(
    'insertFailedGuard writes a failed attempt with %s',
    async (errorClass) => {
      await inTx((tx) => insertFailedGuard(tx, guard({ errorClass })));

      expect(await latest('prompt:w1')).toMatchObject({
        status: 'failed',
        errorClass,
        renderedTextHash: 'h1',
        startedAt: T0,
        finishedAt: T0,
        externalId: null,
      });
    },
  );

  it('insertFailedGuard records a guard failure before any text was rendered', async () => {
    await inTx((tx) => insertFailedGuard(tx, guard({ renderedTextHash: null })));

    expect(await latest('prompt:w1')).toMatchObject({
      renderedTextHash: null,
      status: 'failed',
      errorClass: 'window_closed',
      startedAt: T0,
      finishedAt: T0,
    });
  });

  it('insertFailedGuard rejects an error class that is not a guard failure', async () => {
    const message = await rangeErrorOf(
      inTx((tx) => insertFailedGuard(tx, guard({ errorClass: 'permanent' as 'expired' }))),
    );

    expect(message).toMatch(/insertFailedGuard: errorClass.*: permanent$/);
    expect(await latest('prompt:w1')).toBeNull();
  });
});

describe(`${ADR_0008_ROW_14}`, () => {
  resetBeforeEach();

  it('latestBySendKey picks the newest by started_at among two keys sharing run_id/cursor_seq', async () => {
    // Inserted newest first, so insertion order cannot pass for started_at order.
    const second = await inFlight({ attempt: 2, now: T2 });
    await inFlight({ attempt: 1, now: T0 });
    const retry = await inFlight({ sendKey: 'retry:w1:2', now: T3 });

    expect(await latest('prompt:w1')).toMatchObject({ id: second.id, attempt: 2, startedAt: T2 });
    expect(await latest('retry:w1:2')).toMatchObject({ id: retry.id, startedAt: T3 });
    expect(await latest('prompt:nope')).toBeNull();
  });

  it('chooses the later attempt when timestamps tie regardless of ID order', async () => {
    const older = await inFlight({ id: 'ffffffff-ffff-4fff-8fff-ffffffffffff', attempt: 1 });
    const newer = await inFlight({ id: '00000000-0000-4000-8000-000000000001', attempt: 2 });

    expect(await latest('prompt:w1')).toMatchObject({ id: newer.id, attempt: 2 });
    expect(older.id > newer.id).toBe(true);
  });

  it('chooses the later attempt when the clock moves backward', async () => {
    await inFlight({ attempt: 1, now: T2 });
    const later = await inFlight({ attempt: 2, now: T0 });

    expect(await latest('prompt:w1')).toMatchObject({ id: later.id, attempt: 2 });
  });

  it('finds the earliest unknown attempt for one send key only', async () => {
    await inTx((tx) => insertFailedGuard(tx, guard({ now: T0 })));
    await finished({ sendKey: 'retry:w1:1', now: T1 }, 'unknown');
    await finished({ sendKey: 'prompt:w1', now: T3, attempt: 3 }, 'unknown');
    await finished({ sendKey: 'prompt:w1', now: T2, attempt: 2 }, 'unknown');
    await inFlight({ sendKey: 'prompt:w1', now: T0, attempt: 4 });
    expect(await inTx((tx) => earliestUnknownAttemptStart(tx, 'prompt:w1'))).toEqual(T2);
    expect(await inTx((tx) => earliestUnknownAttemptStart(tx, 'missing'))).toBeNull();
    await expect(inTx((tx) => earliestUnknownAttemptStart(tx, ''))).rejects.toThrow(RangeError);
  });

  it('countUnknownForStep counts across send keys of one step of one run', async () => {
    await finished({ sendKey: 'prompt:w1' }, 'unknown');
    await finished({ sendKey: 'retry:w1:2' }, 'unknown');
    await finished({ sendKey: 'retry:w1:3' }, 'succeeded');
    await finished({ stepId: 's2', sendKey: 'prompt:w2' }, 'unknown');
    await finished({ cursorSeq: 2, sendKey: 'prompt:w3' }, 'unknown');
    await finished({ runId: R2, sendKey: 'prompt:w9' }, 'unknown');
    const count = (stepId: string) =>
      inTx((tx) => countUnknownForStep(tx, { runId: R1, stepId, cursorSeq: 1 }));

    expect(await count('s1')).toBe(2);
    expect(await count('s9')).toBe(0);
  });
});

describe(`${ADR_0008_ROW_7_STEPS}`, () => {
  resetBeforeEach();

  it('earliestAttemptStart is the min started_at of (run_id, cursor_seq)', async () => {
    await inFlight({ sendKey: 'prompt:w1', now: T2 });
    await inFlight({ sendKey: 'retry:w1:2', now: T1 });
    await inFlight({ cursorSeq: 2, sendKey: 'prompt:w2', now: T0 });
    await inFlight({ runId: R2, sendKey: 'prompt:w9', now: T0 });
    const earliest = (cursorSeq: number) =>
      inTx((tx) => earliestAttemptStart(tx, { runId: R1, cursorSeq }));

    expect(await earliest(1)).toEqual(T1);
    expect(await earliest(3)).toBeNull();
  });
});
