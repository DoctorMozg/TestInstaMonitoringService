import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pino from 'pino';
import type { Logger } from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from '#db/automations';
import { pgErrorCode, sqlOf, withTx, type Tx } from '#db/connection';
import { insertAlias } from '#db/contacts';
import { lockUserKey, type UserKey } from '#db/locks';
import { getRun, insertRun, type RunRecord } from '#db/runs';
import { getWait, type WaitRecord } from '#db/waits';
import { rerouteKey } from '#jobs/kinds';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { closeWait } from './closer.ts';
import { openOrQueueWait } from './open-wait.ts';
import { rebindOnPromptSuccess } from './rebind.ts';
import { withRestart } from './user-lock.ts';

const ADR_0002_REBIND =
  'ADR-0002: "it re-keys every `open` or `queued` wait of the old key in that account, and their runs, not only the wait being bound; inserts the alias with `ON CONFLICT DO NOTHING` ...; and enqueues `reroute_unmatched` (dedupe `reroute:<wait_id>:<alias_id>`)"';
const ADR_0002_OPEN_CONFLICT =
  'ADR-0002 Confirmation: "rebind target key already holds an `open` wait: no alias, no re-key" ... "an error is logged and a `wait_unbound` metric fires"';
const ADR_0002_ALIAS_CONFLICT =
  'ADR-0002 Confirmation: "alias insert hits a stored different `igsid`: stored one kept, `wait_unbound` counted, no error raised in the result transaction"';
const ADR_0002_REBIND_WHEN =
  'ADR-0002: "`contact_aliases` ... is written when a rebind sees `recipient_id` differ from the key."';
const ADR_0002_LOCK_ORDER =
  'ADR-0002: "It locks the old and new key in sorted order and reads the new key first."';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const MINUTE_MS = 60_000;
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const QUEUE_CAP = 3;
const ACCT = 'acct-a';
const AUTHOR = 'u-1';
const RECIPIENT = 'igsid-real';
const STORED = 'igsid-stored';
const STEP = 's1';
const DEF = { steps: [{ id: STEP, type: 'collect_input' }] };
const PINO_ERROR = 50;
const silent = pino({ level: 'silent' });

type RebindResult = Awaited<ReturnType<typeof rebindOnPromptSuccess>>;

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
      definition: DEF,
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

function capturingLogger(): { log: Logger; lines: Record<string, unknown>[] } {
  const lines: Record<string, unknown>[] = [];
  const log = pino(
    { level: 'debug' },
    {
      write: (line: string) => {
        lines.push(JSON.parse(line) as Record<string, unknown>);
      },
    },
  );
  return { log, lines };
}

async function seedRun(triggerAuthorId: string): Promise<RunRecord> {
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
      contactIgsid: triggerAuthorId,
      triggerAuthorId,
      triggerCommentAt: T0,
      triggerKey: `ig:comment:${id}`,
      onceKey: null,
      now: T0,
    }),
  );
  return required(run, 'a new run');
}

// A run_moved here is a broken fixture, not a branch under test.
async function seedWait(
  triggerAuthorId: string,
  expected: 'opened' | 'queued',
): Promise<{ run: RunRecord; wait: WaitRecord }> {
  const seeded = await seedRun(triggerAuthorId);
  const now = tick();
  const result = await inTx(async (tx) =>
    openOrQueueWait(tx, {
      run: required(await getRun(tx, seeded.id), `run ${seeded.id}`),
      stepId: STEP,
      promptKind: 'private_reply',
      now,
      queueCap: QUEUE_CAP,
      post: new PostCommit(),
      log: silent,
    }),
  );
  if (result.outcome !== expected) {
    throw new Error(`expected outcome ${expected}, got ${result.outcome}`);
  }
  const wait = required(result.wait, `the ${expected} wait`);
  return { run: await readRun(seeded.id), wait };
}

// The wait and run are read in the rebind's own transaction, as the send-success path does.
async function attempt(
  tx: Tx,
  waitId: string,
  recipientId: string,
  post: PostCommit,
  log: Logger,
): Promise<RebindResult> {
  const wait = required(await getWait(tx, waitId), `wait ${waitId}`);
  const run = required(await getRun(tx, wait.runId), `run ${wait.runId}`);
  return rebindOnPromptSuccess(tx, { wait, run, recipientId, now: clock.now(), post, log });
}

// withRestart may re-run the attempt, so each attempt gets its own PostCommit.
async function rebind(
  waitId: string,
  recipientId: string,
  log: Logger = silent,
): Promise<{ result: RebindResult; post: PostCommit }> {
  let post = new PostCommit();
  const result = await withRestart(tdb.db, (tx) => {
    post = new PostCommit();
    return attempt(tx, waitId, recipientId, post, log);
  });
  return { result, post };
}

async function readRun(id: string): Promise<RunRecord> {
  return required(await inTx((tx) => getRun(tx, id)), `run ${id}`);
}

async function keysOf(waits: WaitRecord[]): Promise<string[]> {
  const rows = await Promise.all(waits.map((w) => inTx((tx) => getWait(tx, w.id))));
  return rows.map((w) => required(w, 'a seeded wait').contactIgsid);
}

async function runContacts(runs: RunRecord[]): Promise<string[]> {
  const rows = await Promise.all(runs.map((r) => readRun(r.id)));
  return rows.map((r) => r.contactIgsid);
}

function aliases(): Promise<{ id: string; comment_author_id: string; igsid: string }[]> {
  return tdb.sql
    .selectFrom('contact_aliases')
    .select(['id', 'comment_author_id', 'igsid'])
    .orderBy('comment_author_id')
    .execute();
}

async function rerouteJobs(): Promise<
  { dedupe_key: string | null; account_id: string | null; payload: unknown }[]
> {
  return tdb.sql
    .selectFrom('jobs')
    .select(['dedupe_key', 'account_id', 'payload'])
    .where('kind', '=', 'reroute_unmatched')
    .orderBy('dedupe_key')
    .execute();
}

async function unboundConflicts(): Promise<number> {
  const { values } = await metrics.waitUnboundTotal.get();
  return values.find((v) => v.labels.cause === 'rebind_conflict')?.value ?? 0;
}

async function snapshot(): Promise<unknown> {
  return {
    waits: await tdb.sql.selectFrom('waits').selectAll().orderBy('id').execute(),
    runs: await tdb.sql.selectFrom('runs').selectAll().orderBy('id').execute(),
    jobs: await tdb.sql.selectFrom('jobs').selectAll().orderBy('id').execute(),
    aliases: await aliases(),
  };
}

function expectReroute(
  jobs: Awaited<ReturnType<typeof rerouteJobs>>,
  bound: { run: RunRecord; wait: WaitRecord },
  aliasId: string,
): void {
  expect(jobs).toEqual([
    {
      dedupe_key: rerouteKey(bound.wait.id, aliasId),
      account_id: ACCT,
      payload: {
        envelope: { runId: bound.run.id, waitId: bound.wait.id, accountId: ACCT },
        body: { waitId: bound.wait.id, aliasId },
      },
    },
  ]);
}

async function backendPid(tx: Tx): Promise<number> {
  const { rows } = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
  return required(rows[0], 'a backend pid').pid;
}

// Polls from a third connection; fails instead of hanging when the racer never blocks behind B.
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

describe(`${ADR_0002_REBIND}`, () => {
  it('re-keys the open wait, a queued wait of the same old key and both runs, inserts the alias and enqueues reroute_unmatched', async () => {
    const bound = await seedWait(AUTHOR, 'opened');
    const queued = await seedWait(AUTHOR, 'queued');
    const other = await seedWait('u-9', 'opened');
    const unboundBefore = await unboundConflicts();

    const { result, post } = await rebind(bound.wait.id, RECIPIENT);
    post.flush();

    expect(result).toBe('rebound');
    expect(await keysOf([bound.wait, queued.wait, other.wait])).toEqual([
      RECIPIENT,
      RECIPIENT,
      'u-9',
    ]);
    expect(await runContacts([bound.run, queued.run, other.run])).toEqual([
      RECIPIENT,
      RECIPIENT,
      'u-9',
    ]);
    const stored = await aliases();
    expect(stored).toMatchObject([{ comment_author_id: AUTHOR, igsid: RECIPIENT }]);
    expectReroute(await rerouteJobs(), bound, required(stored[0], 'the alias').id);
    expect(await unboundConflicts()).toBe(unboundBefore);
  });

  it('the re-keyed waits keep their status: the open one stays open, the queued one stays queued', async () => {
    const bound = await seedWait(AUTHOR, 'opened');
    const queued = await seedWait(AUTHOR, 'queued');

    await rebind(bound.wait.id, RECIPIENT);

    const rows = await tdb.sql
      .selectFrom('waits')
      .select(['id', 'status'])
      .where('contact_igsid', '=', RECIPIENT)
      .orderBy('status')
      .execute();
    expect(rows).toEqual([
      { id: bound.wait.id, status: 'open' },
      { id: queued.wait.id, status: 'queued' },
    ]);
  });
});

describe(`${ADR_0002_OPEN_CONFLICT}`, () => {
  it('returns \'conflict_open_wait\', writes no alias and no re-key, and counts wait_unbound_total{cause="rebind_conflict"} with an error only after commit', async () => {
    await seedWait(RECIPIENT, 'opened');
    const bound = await seedWait(AUTHOR, 'opened');
    const queued = await seedWait(AUTHOR, 'queued');
    const unboundBefore = await unboundConflicts();
    const { log, lines } = capturingLogger();

    const { result, post } = await rebind(bound.wait.id, RECIPIENT, log);

    expect(result).toBe('conflict_open_wait');
    expect(await unboundConflicts()).toBe(unboundBefore);
    expect(lines).toEqual([]);
    post.flush();
    expect(await unboundConflicts()).toBe(unboundBefore + 1);
    expect(lines.filter((l) => l['level'] === PINO_ERROR)).not.toHaveLength(0);
    expect(await keysOf([bound.wait, queued.wait])).toEqual([AUTHOR, AUTHOR]);
    expect(await runContacts([bound.run, queued.run])).toEqual([AUTHOR, AUTHOR]);
    expect(await aliases()).toEqual([]);
    expect(await rerouteJobs()).toEqual([]);
  });

  it('a rolled-back attempt counts nothing once its PostCommit is discarded', async () => {
    await seedWait(RECIPIENT, 'opened');
    const bound = await seedWait(AUTHOR, 'opened');
    const unboundBefore = await unboundConflicts();
    const post = new PostCommit();

    await expect(
      inTx(async (tx) => {
        expect(await attempt(tx, bound.wait.id, RECIPIENT, post, silent)).toBe(
          'conflict_open_wait',
        );
        throw new Error('roll back');
      }),
    ).rejects.toThrow('roll back');
    post.discard();
    post.flush();

    expect(await unboundConflicts()).toBe(unboundBefore);
  });
});

describe(`${ADR_0002_ALIAS_CONFLICT}`, () => {
  it("returns 'alias_conflict': the stored igsid is kept, the re-key stands, reroute uses the stored alias id, counted after commit", async () => {
    await inTx((tx) =>
      insertAlias(tx, {
        id: randomUUID(),
        platform: 'instagram',
        accountId: ACCT,
        commentAuthorId: AUTHOR,
        igsid: STORED,
      }),
    );
    const [storedAlias] = await aliases();
    const storedId = required(storedAlias, 'the stored alias').id;
    // The alias resolves the trigger author, so both waits sit on the stored igsid.
    const bound = await seedWait(AUTHOR, 'opened');
    const queued = await seedWait(AUTHOR, 'queued');
    expect(bound.wait.contactIgsid).toBe(STORED);
    const unboundBefore = await unboundConflicts();
    const { log, lines } = capturingLogger();

    const { result, post } = await rebind(bound.wait.id, RECIPIENT, log);

    expect(result).toBe('alias_conflict');
    expect(await unboundConflicts()).toBe(unboundBefore);
    expect(lines).toEqual([]);
    post.flush();
    expect(await unboundConflicts()).toBe(unboundBefore + 1);
    expect(lines.filter((l) => l['level'] === PINO_ERROR)).not.toHaveLength(0);
    // Keyed by trigger_author_id, so no second row appears for the wait's old key.
    expect(await aliases()).toEqual([{ id: storedId, comment_author_id: AUTHOR, igsid: STORED }]);
    expect(await keysOf([bound.wait, queued.wait])).toEqual([RECIPIENT, RECIPIENT]);
    expect(await runContacts([bound.run, queued.run])).toEqual([RECIPIENT, RECIPIENT]);
    expectReroute(await rerouteJobs(), bound, storedId);
  });
});

describe(`${ADR_0002_REBIND_WHEN}`, () => {
  it("a recipientId equal to the wait's key returns 'unchanged' and writes nothing", async () => {
    const bound = await seedWait(AUTHOR, 'opened');
    await seedWait(AUTHOR, 'queued');
    const before = await snapshot();
    const unboundBefore = await unboundConflicts();

    const { result, post } = await rebind(bound.wait.id, AUTHOR);
    post.flush();

    expect(result).toBe('unchanged');
    expect(await snapshot()).toEqual(before);
    expect(await unboundConflicts()).toBe(unboundBefore);
  });

  it('an empty recipientId is rejected and writes nothing', async () => {
    const bound = await seedWait(AUTHOR, 'opened');
    const before = await snapshot();

    await expect(rebind(bound.wait.id, '')).rejects.toThrow(RangeError);

    expect(await snapshot()).toEqual(before);
  });
});

describe(`${ADR_0002_LOCK_ORDER}`, () => {
  it('does not rebind a promoted wait when the initiating wait closes while locking', async () => {
    const bound = await seedWait(AUTHOR, 'opened');
    const queued = await seedWait(AUTHOR, 'queued');
    const key: UserKey = { platform: 'instagram', accountId: ACCT, igsid: AUTHOR };
    const blockerPid = Promise.withResolvers<number>();
    const closeAndRelease = Promise.withResolvers<void>();
    const blocker = inTx(async (tx) => {
      await lockUserKey(tx, key);
      blockerPid.resolve(await backendPid(tx));
      await closeAndRelease.promise;
      await closeWait(tx, {
        waitId: bound.wait.id,
        to: 'timed_out',
        endReason: 'timed_out',
        runEffect: { kind: 'end' },
        now: clock.now(),
        clock,
        promotion: { quietMs: 30_000, skewMs: 5_000 },
        post: new PostCommit(),
        log: silent,
      });
    });
    void blocker.catch((error: unknown) => blockerPid.reject(error));
    const blockedBy = await blockerPid.promise;
    const rebindPid = Promise.withResolvers<number>();
    let settled = false;
    const rebindResult = inTx(async (tx) => {
      rebindPid.resolve(await backendPid(tx));
      return attempt(tx, bound.wait.id, RECIPIENT, new PostCommit(), silent);
    });
    void rebindResult.then(
      () => {
        settled = true;
      },
      (error: unknown) => {
        settled = true;
        rebindPid.reject(error);
      },
    );
    try {
      await waitUntilBlockedBy(await rebindPid.promise, blockedBy, () => settled);
    } finally {
      closeAndRelease.resolve();
      await Promise.allSettled([blocker, rebindResult]);
    }
    await blocker;
    expect(await rebindResult).toBe('unchanged');
    expect(await keysOf([bound.wait, queued.wait])).toEqual([AUTHOR, AUTHOR]);
    expect(await runContacts([bound.run, queued.run])).toEqual([AUTHOR, AUTHOR]);
    expect((await inTx((tx) => getWait(tx, queued.wait.id)))?.status).toBe('open');
    expect(await aliases()).toEqual([]);
    expect(await rerouteJobs()).toEqual([]);
  });

  it('two rebinds racing old->new and new->old in parallel transactions both settle without a deadlock', async () => {
    const one = await seedWait('u-1', 'opened');
    const two = await seedWait('u-2', 'opened');
    const keyOne: UserKey = { platform: 'instagram', accountId: ACCT, igsid: 'u-1' };
    const keyTwo: UserKey = { ...keyOne, igsid: 'u-2' };

    // B holds both keys, so each racer blocks on its first lock and both start locking together.
    const bPid = Promise.withResolvers<number>();
    const releaseB = Promise.withResolvers<void>();
    const b = inTx(async (tx) => {
      await lockUserKey(tx, keyOne);
      await lockUserKey(tx, keyTwo);
      bPid.resolve(await backendPid(tx));
      await releaseB.promise;
    });
    void b.catch((err: unknown) => {
      bPid.reject(err);
    });
    const blocker = await bPid.promise;

    const racer = (
      waitId: string,
      recipientId: string,
    ): { pid: Promise<number>; done: Promise<RebindResult>; settled: () => boolean } => {
      const pid = Promise.withResolvers<number>();
      let settled = false;
      const done = withRestart(tdb.db, async (tx) => {
        pid.resolve(await backendPid(tx));
        return attempt(tx, waitId, recipientId, new PostCommit(), silent);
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
      return { pid: pid.promise, done, settled: () => settled };
    };
    const forward = racer(one.wait.id, 'u-2');
    const backward = racer(two.wait.id, 'u-1');

    try {
      await waitUntilBlockedBy(await forward.pid, blocker, forward.settled);
      await waitUntilBlockedBy(await backward.pid, blocker, backward.settled);
    } finally {
      releaseB.resolve();
      await Promise.allSettled([forward.done, backward.done, b]);
    }
    await b;
    const outcomes = await Promise.allSettled([forward.done, backward.done]);

    // A 40P01 shows up here as its SQLSTATE, so a deadlock fails with a readable diff.
    expect(
      outcomes.map((o) => (o.status === 'fulfilled' ? o.value : pgErrorCode(o.reason))),
    ).toEqual(['conflict_open_wait', 'conflict_open_wait']);
    expect(await keysOf([one.wait, two.wait])).toEqual(['u-1', 'u-2']);
    expect(await aliases()).toEqual([]);
  });
});
