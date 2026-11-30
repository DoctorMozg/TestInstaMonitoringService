import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from '#db/automations';
import { pgErrorCode, sqlOf, withTx, type Tx } from '#db/connection';
import { insertAlias } from '#db/contacts';
import type { PromptKind } from '#db/enums';
import { lockUserKey, type UserKey } from '#db/locks';
import { advanceRun, endRun, getRun, insertRun, type RunRecord } from '#db/runs';
import { closeWaitCas, countQueued, getWait, rekeyWaits, type WaitRecord } from '#db/waits';
import { PostCommit } from '#shared/post-commit';
import { openOrQueueWait } from './open-wait.ts';
import {
  RestartTransaction,
  lockAuthorKey,
  lockSenderKey,
  lockWaitKey,
  withRestart,
} from './user-lock.ts';

const ADR_0002_OPENING =
  'ADR-0002: "inserts the wait `open` (set `opened_at`, enqueue `send_prompt` with `account_id`, dedupe `prompt:<wait_id>`) if the user has no open wait, else inserts it `queued` with `queued_at`. The step job completes and the run stays on that step."';
const ADR_0002_QUEUE_FULL =
  'ADR-0002: "If three waits are already queued (counted over the re-keyed set), it inserts `expired` with `end_reason = queue_full` and ends the run via `onTimeout`" ... Confirmation: "queue overflow records `queue_full`"';
const ADR_0002_CONTACT =
  'ADR-0002: "Every trigger resolves `from.id` through it before locking or opening a wait, so the lock key, the unique-index key and the router key are one value" ... "Opening a wait also sets `runs.contact_igsid` to the resolved key"';
const ADR_0002_LOCK =
  'ADR-0002: "The per-user advisory lock `pg_advisory_xact_lock(hash(platform, account, key))` is taken on the resolved key. Inbound DMs lock `sender.id`."';
const ADR_0002_RESTART =
  'ADR-0002: "Every path that opens, queues, closes or promotes a wait takes the lock of the key, then re-reads the alias (or the wait\'s key) and, if it changed, restarts the transaction."';
const ADR_0003_CANCEL =
  'ADR-0003: "take that user\'s lock, cancel that key\'s `open` and `queued` waits of runs on this version and those runs" ... Confirmation: "A\'s run is `cancelled` and no further DM goes out for it."';
const ADR_0001_CAS =
  'ADR-0001: "0 rows means another worker moved the run and the step is a no-op."';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const MINUTE_MS = 60_000;
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const QUEUE_CAP = 3;
const ACCT = 'acct-a';
const AUTHOR = 'u-1';
const BOUND = 'igsid-bound';
const STEP = 's1';
const KEY: UserKey = { platform: 'instagram', accountId: ACCT, igsid: AUTHOR };
const BOUND_KEY: UserKey = { ...KEY, igsid: BOUND };
const OTHER_KEY: UserKey = { ...KEY, igsid: 'u-2' };
const DEF1 = { steps: [{ id: STEP, type: 'collect_input' }] };
const log = pino({ level: 'silent' });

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
      definition: DEF1,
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

// contact_igsid defaults to the raw comment author, as the trigger path writes it before resolution.
async function seedRun(
  triggerAuthorId: string = AUTHOR,
  contactIgsid: string = triggerAuthorId,
): Promise<RunRecord> {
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
      contactIgsid,
      triggerAuthorId,
      triggerCommentAt: T0,
      triggerKey: `ig:comment:${id}`,
      onceKey: null,
      now: T0,
    }),
  );
  return required(run, 'a new run');
}

function waitInput(
  run: RunRecord,
  now: Date,
  {
    queueCap = QUEUE_CAP,
    promptKind = 'private_reply',
  }: { queueCap?: number; promptKind?: PromptKind } = {},
): Parameters<typeof openOrQueueWait>[1] {
  return { run, stepId: STEP, promptKind, now, queueCap, post: new PostCommit(), log };
}

type WaitResult = Extract<Awaited<ReturnType<typeof openOrQueueWait>>, { wait: WaitRecord }>;

// Every caller expects a wait row; a run_moved here is a test failure, not a branch.
async function openWait(
  run: RunRecord,
  now: Date,
  opts: { queueCap?: number; promptKind?: PromptKind } = {},
): Promise<WaitResult> {
  const result = await inTx((tx) => openOrQueueWait(tx, waitInput(run, now, opts)));
  if (result.wait === null) throw new Error(`expected a wait, got outcome ${result.outcome}`);
  return result;
}

async function addAlias(commentAuthorId: string, igsid: string): Promise<void> {
  await inTx((tx) =>
    insertAlias(tx, {
      id: randomUUID(),
      platform: 'instagram',
      accountId: ACCT,
      commentAuthorId,
      igsid,
    }),
  );
}

async function readRun(id: string): Promise<RunRecord> {
  return required(await inTx((tx) => getRun(tx, id)), `run ${id}`);
}

function allJobs(): Promise<
  {
    kind: string;
    dedupe_key: string | null;
    account_id: string | null;
    run_at: Date;
    payload: unknown;
  }[]
> {
  return tdb.sql
    .selectFrom('jobs')
    .select(['kind', 'dedupe_key', 'account_id', 'run_at', 'payload'])
    .orderBy('created_at')
    .orderBy('dedupe_key')
    .execute();
}

async function waitsOfRun(runId: string): Promise<{ id: string; status: string }[]> {
  return tdb.sql.selectFrom('waits').select(['id', 'status']).where('run_id', '=', runId).execute();
}

async function backendPid(tx: Tx): Promise<number> {
  const { rows } = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
  return required(rows[0], 'a backend pid').pid;
}

// 'held' when another transaction holds the key's advisory lock; lock_timeout bounds the probe.
async function probeKeyLock(key: UserKey): Promise<'free' | 'held'> {
  try {
    await inTx(async (tx) => {
      await sql`SET LOCAL lock_timeout = '200ms'`.execute(sqlOf(tx));
      await lockUserKey(tx, key);
    });
    return 'free';
  } catch (err) {
    if (pgErrorCode(err) === '55P03') return 'held';
    throw err;
  }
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

// B takes a lock and makes an uncommitted write; A, under withRestart, must block behind B.
async function raceBehindB<TResult>(
  holdB: (tx: Tx) => Promise<void>,
  attemptA: (tx: Tx) => Promise<TResult>,
): Promise<{ result: TResult; attempts: number; thrown: unknown[] }> {
  const bPid = Promise.withResolvers<number>();
  const releaseB = Promise.withResolvers<void>();
  const b = inTx(async (tx) => {
    await holdB(tx);
    bPid.resolve(await backendPid(tx));
    await releaseB.promise;
  });
  // B cannot finish before reporting its pid (it waits on releaseB), so only its failure matters.
  void b.catch((err: unknown) => {
    bPid.reject(err);
  });
  const blocker = await bPid.promise;

  const aPid = Promise.withResolvers<number>();
  const thrown: unknown[] = [];
  let attempts = 0;
  let aSettled = false;
  const a = withRestart(tdb.db, async (tx) => {
    attempts += 1;
    if (attempts === 1) aPid.resolve(await backendPid(tx));
    try {
      return await attemptA(tx);
    } catch (err) {
      thrown.push(err);
      throw err;
    }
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
    // Settles both even when the poll threw, so no rejection goes unhandled.
    await Promise.allSettled([a, b]);
  }
  await b;
  return { result: await a, attempts, thrown };
}

describe(`${ADR_0002_OPENING}`, () => {
  it('the first wait for a key opens and enqueues one send_prompt deduped prompt:<wait_id>', async () => {
    const run = await seedRun();
    const now = tick();

    const { outcome, wait } = await openWait(run, now);

    expect(outcome).toBe('opened');
    expect(wait).toMatchObject({
      runId: run.id,
      stepId: STEP,
      promptKind: 'private_reply',
      platform: 'instagram',
      accountId: ACCT,
      contactIgsid: AUTHOR,
      status: 'open',
      openedAt: now,
      queuedAt: null,
      promptSentAt: null,
    });
    expect(await inTx((tx) => getWait(tx, wait.id))).toEqual(wait);
    expect(await allJobs()).toEqual([
      {
        kind: 'send_prompt',
        dedupe_key: `prompt:${wait.id}`,
        account_id: run.accountId,
        run_at: now,
        payload: {
          envelope: { runId: run.id, waitId: wait.id, accountId: run.accountId },
          body: { waitId: wait.id },
        },
      },
    ]);
  });

  it('a second run for the same key queues with queued_at and enqueues no new send_prompt', async () => {
    const first = await openWait(await seedRun(), tick());
    const second = await seedRun();
    const now = tick();

    const { outcome, wait } = await openWait(second, now);

    expect(outcome).toBe('queued');
    expect(wait).toMatchObject({
      runId: second.id,
      contactIgsid: AUTHOR,
      status: 'queued',
      queuedAt: now,
      openedAt: null,
    });
    expect(await inTx((tx) => getWait(tx, first.wait.id))).toMatchObject({ status: 'open' });
    expect((await allJobs()).map((j) => j.dedupe_key)).toEqual([`prompt:${first.wait.id}`]);
  });

  it('once the open wait is closed, the next run for the key opens with its own send_prompt', async () => {
    const first = await openWait(await seedRun(), tick());
    await inTx((tx) =>
      closeWaitCas(tx, {
        id: first.wait.id,
        from: ['open'],
        to: 'satisfied',
        endReason: 'answered',
      }),
    );

    const { outcome, wait } = await openWait(await seedRun(), tick());

    expect(outcome).toBe('opened');
    expect((await allJobs()).map((j) => [j.kind, j.dedupe_key])).toEqual([
      ['send_prompt', `prompt:${first.wait.id}`],
      ['send_prompt', `prompt:${wait.id}`],
    ]);
  });

  it('a dm promptKind is stored on both the opened and the queued wait', async () => {
    const opened = await openWait(await seedRun(), tick(), { promptKind: 'dm' });
    const queued = await openWait(await seedRun(), tick(), { promptKind: 'dm' });

    expect([opened.outcome, queued.outcome]).toEqual(['opened', 'queued']);
    for (const { wait } of [opened, queued]) {
      expect(wait.promptKind).toBe('dm');
      expect(await inTx((tx) => getWait(tx, wait.id))).toMatchObject({ promptKind: 'dm' });
    }
  });

  it('opening and queueing leave the run active on its step', async () => {
    const opened = await seedRun();
    const queued = await seedRun();
    await openWait(opened, tick());
    await openWait(queued, tick());

    for (const run of [opened, queued]) {
      expect(await readRun(run.id)).toMatchObject({
        status: 'active',
        endReason: null,
        cursor: run.cursor,
        version: run.version,
      });
    }
  });
});

describe(`${ADR_0002_QUEUE_FULL}`, () => {
  it('with three queued the next run is expired/queue_full and its run ended/queue_full', async () => {
    const opened = await openWait(await seedRun(), tick());
    for (let i = 0; i < QUEUE_CAP; i++) {
      expect((await openWait(await seedRun(), tick())).outcome).toBe('queued');
    }
    const overflow = await seedRun();
    const now = tick();

    const { outcome, wait } = await openWait(overflow, now);

    expect(outcome).toBe('queue_full');
    expect(wait).toMatchObject({
      runId: overflow.id,
      contactIgsid: AUTHOR,
      status: 'expired',
      endReason: 'queue_full',
      openedAt: null,
      queuedAt: now,
    });
    expect(await inTx((tx) => getWait(tx, wait.id))).toEqual(wait);
    expect(await readRun(overflow.id)).toMatchObject({
      status: 'ended',
      endReason: 'queue_full',
      endedAt: now,
    });
    expect(await inTx((tx) => countQueued(tx, KEY))).toBe(QUEUE_CAP);
    expect((await allJobs()).map((j) => j.dedupe_key)).toEqual([`prompt:${opened.wait.id}`]);
  });

  it('the cap is queueCap: with queueCap 1 and one queued the next run overflows', async () => {
    await openWait(await seedRun(), tick(), { queueCap: 1 });
    expect((await openWait(await seedRun(), tick(), { queueCap: 1 })).outcome).toBe('queued');

    const { outcome, wait } = await openWait(await seedRun(), tick(), { queueCap: 1 });

    expect(outcome).toBe('queue_full');
    expect(wait).toMatchObject({ status: 'expired', endReason: 'queue_full' });
  });

  it('queued waits of authors aliased to the resolved key count toward its cap, and the overflow run is re-pointed', async () => {
    await addAlias(AUTHOR, BOUND);
    await addAlias('u-3', BOUND);
    expect((await openWait(await seedRun(BOUND), tick())).outcome).toBe('opened');
    for (const author of [BOUND, AUTHOR, 'u-3']) {
      expect((await openWait(await seedRun(author), tick())).outcome).toBe('queued');
    }
    const overflow = await seedRun(AUTHOR);
    const now = tick();

    const { outcome, wait } = await openWait(overflow, now);

    expect(outcome).toBe('queue_full');
    expect(wait).toMatchObject({ contactIgsid: BOUND, status: 'expired', endReason: 'queue_full' });
    expect(await readRun(overflow.id)).toMatchObject({
      status: 'ended',
      endReason: 'queue_full',
      contactIgsid: BOUND,
    });
    expect(await inTx((tx) => countQueued(tx, BOUND_KEY))).toBe(QUEUE_CAP);
  });

  it('a full queue on one key does not affect another author, whose wait opens with its own send_prompt', async () => {
    await openWait(await seedRun(), tick());
    for (let i = 0; i < QUEUE_CAP; i++) {
      expect((await openWait(await seedRun(), tick())).outcome).toBe('queued');
    }
    const other = await seedRun(OTHER_KEY.igsid);
    const now = tick();

    const { outcome, wait } = await openWait(other, now);

    expect(outcome).toBe('opened');
    expect(wait).toMatchObject({ contactIgsid: OTHER_KEY.igsid, status: 'open', openedAt: now });
    const prompts = (await allJobs()).filter((j) => j.dedupe_key === `prompt:${wait.id}`);
    expect(prompts).toMatchObject([{ kind: 'send_prompt', account_id: ACCT, run_at: now }]);
  });

  it("a lost CAS when ending the overflow run records nothing: run_moved, no expired wait, the run stays active at the other writer's version", async () => {
    const opened = await openWait(await seedRun(), tick());
    for (let i = 0; i < QUEUE_CAP; i++) {
      expect((await openWait(await seedRun(), tick())).outcome).toBe('queued');
    }
    const overflow = await seedRun();
    const now = tick();

    // B holds no user lock, only the row lock of its uncommitted CAS: A's re-read passes, then its
    // first write to the run blocks, so A's own CAS runs against B's committed version.
    const { result, attempts, thrown } = await raceBehindB(
      async (tx) => {
        required(
          await advanceRun(tx, {
            id: overflow.id,
            expectedVersion: overflow.version,
            nextCursor: overflow.cursor + 1,
          }),
          'the other writer CAS',
        );
      },
      (tx) => openOrQueueWait(tx, waitInput(overflow, now)),
    );

    expect(result).toEqual({ outcome: 'run_moved', wait: null });
    expect(attempts).toBe(1);
    expect(thrown).toEqual([]);
    expect(await waitsOfRun(overflow.id)).toEqual([]);
    expect(await inTx((tx) => countQueued(tx, KEY))).toBe(QUEUE_CAP);
    expect((await allJobs()).map((j) => j.dedupe_key)).toEqual([`prompt:${opened.wait.id}`]);
    expect(await readRun(overflow.id)).toMatchObject({
      status: 'active',
      endReason: null,
      endedAt: null,
      version: overflow.version + 1,
    });
  });
});

describe(`${ADR_0003_CANCEL}`, () => {
  it('a run cancelled under the user lock while openOrQueueWait waits on it opens nothing: run_moved, no wait, no send_prompt', async () => {
    const run = await seedRun(AUTHOR, 'pre-lock-contact');
    const now = tick();

    // B plays cancel_runs: it cancels the run under KEY's lock, and A, holding the pre-cancel run, blocks.
    const { result, attempts, thrown } = await raceBehindB(
      async (tx) => {
        await lockUserKey(tx, KEY);
        required(
          await endRun(tx, {
            id: run.id,
            expectedVersion: run.version,
            status: 'cancelled',
            endReason: 'cancelled',
            now,
          }),
          'the cancel CAS',
        );
      },
      (tx) => openOrQueueWait(tx, waitInput(run, now)),
    );

    expect(result).toEqual({ outcome: 'run_moved', wait: null });
    expect(attempts).toBe(1);
    expect(thrown).toEqual([]);
    expect(await waitsOfRun(run.id)).toEqual([]);
    expect(await allJobs()).toEqual([]);
    expect(await readRun(run.id)).toMatchObject({
      status: 'cancelled',
      endReason: 'cancelled',
      contactIgsid: 'pre-lock-contact',
    });
  });
});

describe(`${ADR_0001_CAS}`, () => {
  it("a run advanced past the caller's version while still active is a no-op: run_moved, nothing written, logged at info only after commit", async () => {
    const run = await seedRun(AUTHOR, 'pre-lock-contact');
    required(
      await inTx((tx) =>
        advanceRun(tx, { id: run.id, expectedVersion: run.version, nextCursor: run.cursor + 1 }),
      ),
      'the advance CAS',
    );
    const lines: Record<string, unknown>[] = [];
    const captured = pino(
      { level: 'info' },
      {
        write: (line: string) => {
          lines.push(JSON.parse(line) as Record<string, unknown>);
        },
      },
    );
    const post = new PostCommit();

    const result = await inTx((tx) =>
      openOrQueueWait(tx, { ...waitInput(run, tick()), post, log: captured }),
    );

    expect(result).toEqual({ outcome: 'run_moved', wait: null });
    expect(lines).toEqual([]);
    post.flush();
    expect(lines).toMatchObject([
      {
        level: 30,
        msg: 'wait not opened: run moved',
        runId: run.id,
        expectedVersion: run.version,
        version: run.version + 1,
        status: 'active',
      },
    ]);
    expect(await waitsOfRun(run.id)).toEqual([]);
    expect(await allJobs()).toEqual([]);
    expect(await readRun(run.id)).toMatchObject({
      status: 'active',
      endReason: null,
      version: run.version + 1,
      contactIgsid: 'pre-lock-contact',
    });
  });

  it('a run id that no longer exists throws naming the id and writes nothing', async () => {
    const run = await seedRun();
    const ghost = { ...run, id: randomUUID() };

    await expect(inTx((tx) => openOrQueueWait(tx, waitInput(ghost, tick())))).rejects.toThrow(
      `openOrQueueWait: no run with id ${ghost.id}`,
    );
    expect(await allJobs()).toEqual([]);
    expect(await tdb.sql.selectFrom('waits').select('id').execute()).toEqual([]);
  });
});

describe(`${ADR_0002_CONTACT}`, () => {
  it('lockAuthorKey returns the raw fromId when no alias exists and the alias igsid when one does', async () => {
    await addAlias('u-aliased', BOUND);

    const [raw, resolved] = await inTx(async (tx) => [
      await lockAuthorKey(tx, { platform: 'instagram', accountId: ACCT, fromId: AUTHOR }),
      await lockAuthorKey(tx, { platform: 'instagram', accountId: ACCT, fromId: 'u-aliased' }),
    ]);

    expect(raw).toEqual(KEY);
    expect(resolved).toEqual(BOUND_KEY);
  });

  it('opening sets runs.contact_igsid and the wait key to the alias-resolved igsid', async () => {
    await addAlias(AUTHOR, BOUND);
    const run = await seedRun(AUTHOR);

    const { outcome, wait } = await openWait(run, tick());

    expect(outcome).toBe('opened');
    expect(wait.contactIgsid).toBe(BOUND);
    expect((await readRun(run.id)).contactIgsid).toBe(BOUND);
  });

  // A stale runs.contact_igsid must not leak into the key: it is derived from trigger_author_id.
  it.each<[string, boolean, string]>([
    ['the alias igsid when an alias exists', true, BOUND],
    ['the raw trigger author when none exists', false, AUTHOR],
  ])(
    'the wait key comes from trigger_author_id, not a stale contact_igsid: %s',
    async (_, aliased, expected) => {
      if (aliased) await addAlias(AUTHOR, BOUND);
      const run = await seedRun(AUTHOR, 'stale-igsid');

      const { wait } = await openWait(run, tick());

      expect(wait.contactIgsid).toBe(expected);
      expect((await readRun(run.id)).contactIgsid).toBe(expected);
    },
  );

  it('an aliased author queues behind an open wait on the resolved key and its run is re-pointed', async () => {
    const boundRun = await seedRun(BOUND);
    expect((await openWait(boundRun, tick())).outcome).toBe('opened');
    await addAlias(AUTHOR, BOUND);
    const aliasedRun = await seedRun(AUTHOR);

    const { outcome, wait } = await openWait(aliasedRun, tick());

    expect(outcome).toBe('queued');
    expect(wait.contactIgsid).toBe(BOUND);
    expect((await readRun(aliasedRun.id)).contactIgsid).toBe(BOUND);
  });
});

describe(`${ADR_0002_LOCK}`, () => {
  it('lockAuthorKey holds the lock of the resolved key, not the raw author id', async () => {
    await addAlias(AUTHOR, BOUND);

    await inTx(async (tx) => {
      await lockAuthorKey(tx, { platform: 'instagram', accountId: ACCT, fromId: AUTHOR });
      expect(await probeKeyLock(BOUND_KEY)).toBe('held');
      expect(await probeKeyLock(KEY)).toBe('free');
    });
  });

  it('lockSenderKey holds the sender key lock until the transaction ends', async () => {
    await inTx(async (tx) => {
      await lockSenderKey(tx, KEY);
      expect(await probeKeyLock(KEY)).toBe('held');
      expect(await probeKeyLock(OTHER_KEY)).toBe('free');
    });
    expect(await probeKeyLock(KEY)).toBe('free');
  });

  it('lockWaitKey locks the wait key and returns the wait', async () => {
    const { wait } = await openWait(await seedRun(), tick());

    await inTx(async (tx) => {
      expect(await lockWaitKey(tx, wait.id)).toEqual(wait);
      expect(await probeKeyLock(KEY)).toBe('held');
    });
  });

  it('lockWaitKey returns null for an unknown wait id', async () => {
    expect(await inTx((tx) => lockWaitKey(tx, randomUUID()))).toBeNull();
  });

  it('openOrQueueWait holds the lock of the alias-resolved key, not the raw author id', async () => {
    await addAlias(AUTHOR, BOUND);
    const run = await seedRun(AUTHOR);

    await inTx(async (tx) => {
      await openOrQueueWait(tx, waitInput(run, tick()));
      expect(await probeKeyLock(BOUND_KEY)).toBe('held');
      expect(await probeKeyLock(KEY)).toBe('free');
    });
  });
});

describe(`${ADR_0002_RESTART}`, () => {
  // B holds the raw key's lock with an uncommitted alias, so A resolves the raw key and then blocks.
  async function holdRawKeyWithAlias(tx: Tx): Promise<void> {
    await lockUserKey(tx, KEY);
    await insertAlias(tx, {
      id: randomUUID(),
      platform: 'instagram',
      accountId: ACCT,
      commentAuthorId: AUTHOR,
      igsid: BOUND,
    });
  }

  it('an alias written by another transaction between resolve and re-read restarts lockAuthorKey; withRestart succeeds on the second try', async () => {
    const { result, attempts, thrown } = await raceBehindB(holdRawKeyWithAlias, (tx) =>
      lockAuthorKey(tx, { platform: 'instagram', accountId: ACCT, fromId: AUTHOR }),
    );

    expect(attempts).toBe(2);
    expect(thrown).toHaveLength(1);
    expect(thrown[0]).toBeInstanceOf(RestartTransaction);
    expect(result).toEqual(BOUND_KEY);
  });

  it('an alias written by another transaction while openOrQueueWait waits on the raw key restarts it; the retry opens one wait on the resolved key', async () => {
    const run = await seedRun(AUTHOR);
    const now = tick();

    const { result, attempts, thrown } = await raceBehindB(holdRawKeyWithAlias, (tx) =>
      openOrQueueWait(tx, waitInput(run, now)),
    );

    expect(attempts).toBe(2);
    expect(thrown).toHaveLength(1);
    expect(thrown[0]).toBeInstanceOf(RestartTransaction);
    expect(result.outcome).toBe('opened');
    const wait = required(result.wait, 'the opened wait');
    expect(wait.contactIgsid).toBe(BOUND);
    expect((await readRun(run.id)).contactIgsid).toBe(BOUND);
    const waits = await tdb.sql
      .selectFrom('waits')
      .select('id')
      .where('run_id', '=', run.id)
      .execute();
    expect(waits.map((w) => w.id)).toEqual([wait.id]);
    expect((await allJobs()).map((j) => [j.kind, j.dedupe_key])).toEqual([
      ['send_prompt', `prompt:${wait.id}`],
    ]);
  });

  it("a re-key committed while lockWaitKey waits on the old key's lock restarts it; withRestart returns the wait on the new key", async () => {
    const { wait } = await openWait(await seedRun(), tick());
    // B holds KEY's lock with the wait re-keyed but uncommitted, so A reads key KEY and then blocks.
    const { result, attempts, thrown } = await raceBehindB(
      async (tx) => {
        await lockUserKey(tx, KEY);
        await rekeyWaits(tx, {
          platform: 'instagram',
          accountId: ACCT,
          oldIgsid: AUTHOR,
          newIgsid: BOUND,
        });
      },
      (tx) => lockWaitKey(tx, wait.id),
    );

    expect(attempts).toBe(2);
    expect(thrown).toHaveLength(1);
    expect(thrown[0]).toBeInstanceOf(RestartTransaction);
    expect(result).toMatchObject({ id: wait.id, contactIgsid: BOUND, status: 'open' });
  });

  it('withRestart re-runs the whole transaction, so a restarted attempt leaves no writes', async () => {
    let attempts = 0;

    const result = await withRestart(tdb.db, async (tx) => {
      attempts += 1;
      await insertAlias(tx, {
        id: randomUUID(),
        platform: 'instagram',
        accountId: ACCT,
        commentAuthorId: `author-${String(attempts)}`,
        igsid: BOUND,
      });
      if (attempts === 1) throw new RestartTransaction('alias changed');
      return attempts;
    });

    expect(result).toBe(2);
    const authors = await tdb.sql
      .selectFrom('contact_aliases')
      .select('comment_author_id')
      .execute();
    expect(authors.map((r) => r.comment_author_id)).toEqual(['author-2']);
  });

  it('withRestart succeeds on the third try after two RestartTransaction throws under the default maxTries', async () => {
    let attempts = 0;

    const result = await withRestart(tdb.db, async () => {
      attempts += 1;
      // Yields once so each attempt is truly async, as a real transaction body would be.
      await delay(0);
      if (attempts < 3) throw new RestartTransaction('alias changed');
      return 'done';
    });

    expect(result).toBe('done');
    expect(attempts).toBe(3);
  });

  it('withRestart rethrows any other error at once, after one attempt', async () => {
    const boom = new Error('boom');
    let attempts = 0;

    const run = withRestart(tdb.db, async () => {
      attempts += 1;
      await delay(0);
      throw boom;
    });

    await expect(run).rejects.toBe(boom);
    expect(attempts).toBe(1);
  });

  it.each<[string, number | undefined, number]>([
    ['the default of 3', undefined, 3],
    ['an explicit maxTries of 2', 2, 2],
  ])('withRestart rethrows RestartTransaction after %s tries', async (_, maxTries, expected) => {
    let attempts = 0;

    const run = withRestart(
      tdb.db,
      async () => {
        attempts += 1;
        await delay(0);
        throw new RestartTransaction('alias changed');
      },
      maxTries,
    );

    await expect(run).rejects.toBeInstanceOf(RestartTransaction);
    expect(attempts).toBe(expected);
  });
});
