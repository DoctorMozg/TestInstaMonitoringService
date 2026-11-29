import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import {
  createAutomation,
  disableAutomation,
  enableAutomation,
  getAutomation,
  getVersion,
  getVersionById,
  listAutomations,
  listEnabledAutomationIds,
  listEnabledWithDefinitions,
  listVersions,
  lockAutomationForShare,
  publishVersion,
  readRawStepType,
  updateAutomation,
  type AutomationRecord,
  type AutomationVersionRecord,
} from './automations.ts';
import { sqlOf, withTx, type Tx } from './connection.ts';
import type { RunEndReason, RunStatus } from './enums.ts';

const ADR_0008_ROW_6 =
  'ADR-0008 row 6: "Create publishes version 1 in the same transaction" ... "renaming creates no version"';
const ADR_0008_ROW_6_FOLLOW_ON =
  'ADR-0008 follow-on, row 6: "two concurrent publishes get versions n and n+1"';
const ADR_0008_ROW_19 = 'ADR-0008 row 19: "create without `priority` gets 0"';
const ADR_0003_DISABLE =
  'ADR-0003: "Run creation reads the automation row `FOR SHARE`" ... "disable\'s `UPDATE` takes the row lock" ... "Versions are listed after the `UPDATE`, in the same transaction"';
const ADR_0008_ROW_7 =
  'ADR-0008 row 7: "`automations (account_id) WHERE disabled_mode IS NULL` for routing\'s load of the enabled automations"';
const ADR_0008_ROW_13_KEYSET = 'ADR-0008 follow-on, row 13: "keyset pages stable under inserts"';
const ADR_0008_ROW_13_ACCOUNT = 'ADR-0008 row 13: "A resource of another account answers 404"';
const ADR_0008_ROW_15 =
  'ADR-0008 row 15: "reading the step\'s `type` from the pinned version\'s stored definition through a raw jsonb path" ... "A null or unknown `type` is treated as not `reply_comment`"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:01:00.000Z');
const T2 = new Date('2026-01-01T00:02:00.000Z');
const NEWER_THAN_ALL = new Date('2026-01-01T01:00:00.000Z');
const MINUTE_MS = 60_000;
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const DEF1 = { steps: [{ id: 's1', type: 'reply_comment' }] };
const DEF2 = {
  steps: [
    { id: 's1', type: 'reply_comment' },
    { id: 's2', type: 'send_dm' },
  ],
};
const DEF3 = { steps: [{ id: 's1', type: 'send_dm' }] };
const END_REASON_BY_STATUS: Record<RunStatus, RunEndReason | null> = {
  active: null,
  ended: 'completed',
  failed: 'send_failed',
  cancelled: 'cancelled',
};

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

type Created = { automation: AutomationRecord; version: AutomationVersionRecord };

function create(
  opts: {
    id?: string;
    accountId?: string;
    name?: string;
    priority?: number;
    now?: Date;
    definition?: unknown;
  } = {},
): Promise<Created> {
  return withTx(tdb.db, (tx) =>
    createAutomation(tx, {
      id: opts.id ?? randomUUID(),
      accountId: opts.accountId ?? ACCT_A,
      name: opts.name ?? 'Pricing',
      versionId: randomUUID(),
      definition: opts.definition ?? DEF1,
      now: opts.now ?? T0,
      ...(opts.priority === undefined ? {} : { priority: opts.priority }),
    }),
  );
}

function publish(
  automationId: string,
  accountId = ACCT_A,
  definition: unknown = DEF2,
  now = T0,
): Promise<AutomationVersionRecord | null> {
  return withTx(tdb.db, (tx) =>
    publishVersion(tx, { automationId, accountId, versionId: randomUUID(), definition, now }),
  );
}

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

async function insertRun(
  automationId: string,
  versionId: string,
  status: RunStatus,
): Promise<void> {
  const id = randomUUID();
  await tdb.sql
    .insertInto('runs')
    .values({
      id,
      automation_id: automationId,
      automation_version_id: versionId,
      platform: 'instagram',
      account_id: ACCT_A,
      trigger_comment_id: `c-${id}`,
      post_id: 'p-1',
      contact_igsid: 'u-1',
      trigger_author_id: 'u-1',
      trigger_comment_at: T0,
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

describe(`${ADR_0008_ROW_6}`, () => {
  it('create returns version 1 and sets current_version_id', async () => {
    const { automation, version } = await create({ now: T0, name: 'Pricing', definition: DEF1 });

    expect(version.version).toBe(1);
    expect(version.automationId).toBe(automation.id);
    expect(version.definition).toEqual(DEF1);
    expect(version.createdAt).toEqual(T0);
    expect(automation.currentVersionId).toBe(version.id);
    expect(automation.createdAt).toEqual(T0);
    expect(automation.accountId).toBe(ACCT_A);
    expect(automation.name).toBe('Pricing');
    expect(automation.disabledMode).toBeNull();
    // A fresh transaction sees the row only if the commit passed the deferred FK check.
    expect(await inTx((tx) => getAutomation(tx, ACCT_A, automation.id))).toEqual(automation);
  });

  it('a rename changes no version; an empty patch returns the current record', async () => {
    const { automation } = await create();

    const renamed = required(
      await inTx((tx) => updateAutomation(tx, ACCT_A, automation.id, { name: 'Renamed' })),
      'the renamed automation',
    );
    expect(renamed.name).toBe('Renamed');
    expect(renamed.currentVersionId).toBe(automation.currentVersionId);
    expect(await inTx((tx) => listVersions(tx, ACCT_A, automation.id))).toHaveLength(1);

    const reprioritized = await inTx((tx) =>
      updateAutomation(tx, ACCT_A, automation.id, { priority: 5 }),
    );
    expect(reprioritized).toEqual({ ...renamed, priority: 5 });

    expect(await inTx((tx) => updateAutomation(tx, ACCT_A, automation.id, {}))).toEqual(
      reprioritized,
    );
    expect(await inTx((tx) => listVersions(tx, ACCT_A, automation.id))).toHaveLength(1);
  });

  it('publish numbers versions max + 1 and moves current_version_id', async () => {
    const { automation, version: v1 } = await create({ definition: DEF1 });

    const v2 = required(await publish(automation.id, ACCT_A, DEF2, T1), 'version 2');
    const v3 = required(await publish(automation.id, ACCT_A, DEF3, T2), 'version 3');

    expect([v2.version, v3.version]).toEqual([2, 3]);
    expect(v2.createdAt).toEqual(T1);
    expect(v2.definition).toEqual(DEF2);
    const current = await inTx((tx) => getAutomation(tx, ACCT_A, automation.id));
    expect(current?.currentVersionId).toBe(v3.id);

    const versions = await inTx((tx) => listVersions(tx, ACCT_A, automation.id));
    expect(versions).toEqual([v1, v2, v3]);
    expect(versions.map((v) => v.definition)).toEqual([DEF1, DEF2, DEF3]);
    expect(await inTx((tx) => getVersion(tx, ACCT_A, automation.id, 2))).toEqual(v2);
    expect(await inTx((tx) => getVersion(tx, ACCT_A, automation.id, 9))).toBeNull();
    expect(await inTx((tx) => getVersionById(tx, v2.id))).toEqual(v2);
    expect(await inTx((tx) => getVersionById(tx, randomUUID()))).toBeNull();
  });
});

describe(`${ADR_0008_ROW_19}`, () => {
  it('priority defaults to 0 when omitted and keeps an explicit value', async () => {
    const omitted = await create();
    const explicit = await create({ priority: 7 });

    expect(omitted.automation.priority).toBe(0);
    expect(explicit.automation.priority).toBe(7);
  });
});

describe(`${ADR_0008_ROW_6_FOLLOW_ON}`, () => {
  it('two concurrent publishes on one automation get versions n and n+1, and both commit', async () => {
    const { automation } = await create();
    const publishIn = (tx: Tx, definition: unknown): Promise<AutomationVersionRecord | null> =>
      publishVersion(tx, {
        automationId: automation.id,
        accountId: ACCT_A,
        versionId: randomUUID(),
        definition,
        now: T1,
      });

    const a = holdTx((tx) => publishIn(tx, DEF2));
    let b: Started<AutomationVersionRecord | null> | undefined;
    try {
      await a.ready;
      const aPid = await a.pid;
      b = startTx((tx) => publishIn(tx, DEF3));

      expect(await blockersOf(b)).toEqual([aPid]);
      expect(b.isSettled()).toBe(false);

      a.release();
      const [va, vb] = await Promise.all([a.done, b.done]);
      expect(va?.version).toBe(2);
      expect(vb?.version).toBe(3);
      const current = await inTx((tx) => getAutomation(tx, ACCT_A, automation.id));
      expect(current?.currentVersionId).toBe(vb?.id);
      const versions = await inTx((tx) => listVersions(tx, ACCT_A, automation.id));
      expect(versions.map((v) => v.version)).toEqual([1, 2, 3]);
    } finally {
      a.release();
      await Promise.allSettled([a.done, b?.done]);
    }
  });
});

describe(`${ADR_0003_DISABLE}`, () => {
  it('disable blocks while another transaction holds FOR SHARE on the automation row', async () => {
    const { automation } = await create();

    const a = holdTx((tx) => lockAutomationForShare(tx, automation.id));
    let b: Started<Awaited<ReturnType<typeof disableAutomation>>> | undefined;
    try {
      expect((await a.ready)?.id).toBe(automation.id);
      const aPid = await a.pid;
      b = startTx((tx) => disableAutomation(tx, ACCT_A, automation.id, 'stop_new_runs'));

      expect(await blockersOf(b)).toEqual([aPid]);
      expect(b.isSettled()).toBe(false);

      a.release();
      const disabled = required(await b.done, 'the disabled automation');
      expect(disabled.automation.disabledMode).toBe('stop_new_runs');
      expect(disabled.versionIdsWithLiveRuns).toEqual([]);
    } finally {
      a.release();
      await Promise.allSettled([a.done, b?.done]);
    }
  });

  it('disable lists only versions that have active runs, once each, in version order', async () => {
    const { automation, version: v1 } = await create();
    const v2 = required(await publish(automation.id), 'version 2');
    const v3 = required(await publish(automation.id, ACCT_A, DEF3), 'version 3');
    await insertRun(automation.id, v1.id, 'active');
    await insertRun(automation.id, v1.id, 'active');
    await insertRun(automation.id, v1.id, 'ended');
    await insertRun(automation.id, v2.id, 'ended');
    await insertRun(automation.id, v2.id, 'failed');
    await insertRun(automation.id, v2.id, 'cancelled');
    await insertRun(automation.id, v3.id, 'active');

    const disabled = required(
      await inTx((tx) => disableAutomation(tx, ACCT_A, automation.id, 'cancel_in_flight')),
      'the disabled automation',
    );

    expect(disabled.versionIdsWithLiveRuns).toEqual([v1.id, v3.id]);
    expect(disabled.automation.disabledMode).toBe('cancel_in_flight');
  });

  it('re-disable overwrites the mode, enable clears it, and an unknown id locks nothing', async () => {
    const { automation } = await create();
    expect(await inTx((tx) => lockAutomationForShare(tx, randomUUID()))).toBeNull();

    await inTx((tx) => disableAutomation(tx, ACCT_A, automation.id, 'stop_new_runs'));
    const escalated = await inTx((tx) =>
      disableAutomation(tx, ACCT_A, automation.id, 'cancel_in_flight'),
    );
    expect(escalated?.automation.disabledMode).toBe('cancel_in_flight');
    expect(await inTx((tx) => listEnabledAutomationIds(tx, ACCT_A))).toEqual([]);

    const enabled = await inTx((tx) => enableAutomation(tx, ACCT_A, automation.id));
    expect(enabled?.disabledMode).toBeNull();
    expect(await inTx((tx) => listEnabledAutomationIds(tx, ACCT_A))).toEqual([automation.id]);
  });
});

describe(`${ADR_0008_ROW_7}`, () => {
  it("enabled loads return only the account's enabled automations with the current version's definition", async () => {
    const a1 = await create();
    const v2 = required(await publish(a1.automation.id, ACCT_A, DEF2), 'version 2');
    const a2 = await create({ definition: DEF3 });
    await inTx((tx) => disableAutomation(tx, ACCT_A, a2.automation.id, 'stop_new_runs'));
    await create({ accountId: ACCT_B });

    const a1Current = required(
      await inTx((tx) => getAutomation(tx, ACCT_A, a1.automation.id)),
      'automation a1',
    );
    expect(a1Current.currentVersionId).toBe(v2.id);
    expect(await inTx((tx) => listEnabledWithDefinitions(tx, ACCT_A))).toEqual([
      { ...a1Current, definition: DEF2 },
    ]);
    expect(await inTx((tx) => listEnabledAutomationIds(tx, ACCT_A))).toEqual([a1.automation.id]);
  });
});

describe(`${ADR_0008_ROW_13_KEYSET}`, () => {
  const TIE_LO = '00000000-0000-4000-8000-000000000001';
  const TIE_HI = '00000000-0000-4000-8000-000000000002';

  function cursorOf(page: AutomationRecord[]): { createdAt: Date; id: string } {
    const last = required(page.at(-1), 'a non-empty page');
    return { createdAt: last.createdAt, id: last.id };
  }

  it('keyset pages are stable when rows are inserted between page reads', async () => {
    const clock = new FakeClock(T0);
    const rows: { id: string; createdAt: Date }[] = [];
    const add = async (id: string, advanceAfter: boolean): Promise<void> => {
      const createdAt = clock.now();
      await create({ id, now: createdAt });
      rows.push({ id, createdAt });
      if (advanceAfter) clock.advance(MINUTE_MS);
    };
    await add(randomUUID(), true);
    await add(randomUUID(), true);
    await add(TIE_LO, false);
    await add(TIE_HI, true);
    await add(randomUUID(), false);
    await create({ accountId: ACCT_B, now: clock.now() });

    const expected = rows
      .toSorted((x, y) => y.createdAt.getTime() - x.createdAt.getTime() || (y.id < x.id ? -1 : 1))
      .map((r) => r.id);
    // The tie straddles the page 1/2 boundary, so only the id tiebreaker keeps the split stable.
    expect(expected.slice(1, 3)).toEqual([TIE_HI, TIE_LO]);

    const page1 = await inTx((tx) => listAutomations(tx, ACCT_A, { limit: 2 }));
    expect(page1.map((a) => a.id)).toEqual(expected.slice(0, 2));

    await create({ now: NEWER_THAN_ALL });

    const page2 = await inTx((tx) =>
      listAutomations(tx, ACCT_A, { limit: 2, after: cursorOf(page1) }),
    );
    expect(page2.map((a) => a.id)).toEqual(expected.slice(2, 4));
    const page3 = await inTx((tx) =>
      listAutomations(tx, ACCT_A, { limit: 2, after: cursorOf(page2) }),
    );
    expect(page3.map((a) => a.id)).toEqual(expected.slice(4, 5));
    const page4 = await inTx((tx) =>
      listAutomations(tx, ACCT_A, { limit: 2, after: cursorOf(page3) }),
    );
    expect(page4).toEqual([]);

    expect([...page1, ...page2, ...page3].map((a) => a.id)).toEqual(expected);
  });

  it.each([0, -1, 1.5, Number.NaN])('listAutomations rejects limit %s', async (limit) => {
    const rejected = inTx((tx) => listAutomations(tx, ACCT_A, { limit }));

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow(`: ${String(limit)}`);
  });

  it('listAutomations rejects an invalid after.createdAt', async () => {
    const after = { createdAt: new Date(Number.NaN), id: randomUUID() };

    const rejected = inTx((tx) => listAutomations(tx, ACCT_A, { limit: 2, after }));

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow('listAutomations');
  });
});

describe(`${ADR_0008_ROW_13_ACCOUNT}`, () => {
  it("another account's automation reads as not found and its calls write nothing", async () => {
    const { automation } = await create({ name: 'Pricing' });
    const id = automation.id;

    await inTx(async (tx) => {
      expect(await getAutomation(tx, ACCT_B, id)).toBeNull();
      expect(await updateAutomation(tx, ACCT_B, id, { name: 'x' })).toBeNull();
      expect(await updateAutomation(tx, ACCT_B, id, {})).toBeNull();
      expect(await disableAutomation(tx, ACCT_B, id, 'stop_new_runs')).toBeNull();
      expect(await enableAutomation(tx, ACCT_B, id)).toBeNull();
      expect(
        await publishVersion(tx, {
          automationId: id,
          accountId: ACCT_B,
          versionId: randomUUID(),
          definition: DEF2,
          now: T1,
        }),
      ).toBeNull();
      expect(await listVersions(tx, ACCT_B, id)).toEqual([]);
      expect(await getVersion(tx, ACCT_B, id, 1)).toBeNull();
      expect(await listAutomations(tx, ACCT_B, { limit: 10 })).toEqual([]);
      expect(await listEnabledWithDefinitions(tx, ACCT_B)).toEqual([]);
      expect(await listEnabledAutomationIds(tx, ACCT_B)).toEqual([]);
    });

    expect(await inTx((tx) => getAutomation(tx, ACCT_A, id))).toEqual(automation);
    expect(await inTx((tx) => listVersions(tx, ACCT_A, id))).toHaveLength(1);
  });
});

describe(`${ADR_0008_ROW_15}`, () => {
  it('readRawStepType returns the stored type without parsing the definition', async () => {
    const { version } = await create({
      definition: {
        steps: [
          { type: 'reply_comment' },
          { type: 'collect_input' },
          { type: null },
          { id: 'no-type' },
          { type: 'future_step', x: 1 },
        ],
      },
    });
    const { version: noSteps } = await create({ definition: { name: 'no steps' } });

    const types = await inTx(async (tx) => {
      const out: (string | null)[] = [];
      for (const cursor of [0, 1, 2, 3, 4, 5])
        out.push(await readRawStepType(tx, version.id, cursor));
      return out;
    });

    // Index 1 catches a bind typed as text, where `->` looks up a key and yields null.
    expect(types).toEqual(['reply_comment', 'collect_input', null, null, 'future_step', null]);
    expect(await inTx((tx) => readRawStepType(tx, randomUUID(), 0))).toBeNull();
    expect(await inTx((tx) => readRawStepType(tx, noSteps.id, 0))).toBeNull();
  });

  it.each([-1, 1.5, Number.NaN])('readRawStepType rejects cursor %s', async (cursor) => {
    const { version } = await create();

    const rejected = inTx((tx) => readRawStepType(tx, version.id, cursor));

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow(`: ${String(cursor)}`);
  });
});
