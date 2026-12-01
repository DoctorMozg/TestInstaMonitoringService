import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { Writable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pg from 'pg';
import pino from 'pino';
import type { Logger } from 'pino';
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
import type { Json } from '#db/types';
import { metrics } from '#shared/metrics';
import { KIND_SPECS, SEND_KINDS, stepKey, type JobKind } from './kinds.ts';
import type { ClaimedJob, DeadJobInfo, OnDeadHook } from './port.ts';
import { enqueue } from './enqueue.ts';
import { registerOnDead } from './dead.ts';
import { claim } from './claim.ts';
import { activate } from './activate.ts';

// The onDead registry is per test file and has no unregister, so subscription_check is registered
// once in beforeAll and send_prompt is deliberately never registered.

const ADR_0001_CLAIM =
  'ADR-0001: "Two workers never claim the same job; an expired lease is reclaimed, `attempts` is incremented at claim, and a crash loop reaches `dead` at `max_attempts`."';
const ADR_0001_INDEX =
  'ADR-0001: "The reclaim branch uses its index (`EXPLAIN` on a table with many `done` rows)."';
const ADR_0001_PAUSE =
  'ADR-0001: "Claim skips send kinds of paused and `paused_abuse` accounts, and all send kinds while `\'*\'` is paused."';
const MALFORMED =
  'A row whose stored `payload` has no valid `envelope` ends `dead` with reason `malformed_payload`, and the batch still returns the valid jobs.';
const ADR_0001_DEAD_LINE =
  'ADR-0001: "a `dead` job logs an error line with `kind`, `dedupe_key` and `run_id` (if any)"';
const CARRIES =
  'A claimed job carries `body`, `envelope`, `payloadV`, `leaseToken` and `leaseUntil = now + leaseMs` from the row.';
const NO_HOOK =
  'A reclaimed send-kind job at `max_attempts` with no registered hook: `claim` logs at error, leaves it `running`, does not return it, and still returns the other claimable jobs of the batch.';

const T0 = new Date('2026-01-01T12:00:00.000Z');
const PAST = new Date('2026-01-01T11:00:00.000Z');
const HOUR_MS = 3_600_000;
const LEASE_MS = 30_000;
const EXPIRED_LEASE = new Date(T0.getTime() - 1_000);
const LEASE_EXHAUSTED = 'lease expired at max_attempts';
const ACCT_A = 'acct-a';
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const BUCKETS = { prCapacity: 10, prRefillPerHour: 10, sendCapacity: 10, sendRefillPerSecond: 1 };
const BLOCK_DEADLINE_MS = 3_000;
const DONE_ROWS = 20_000;
const PINO_ERROR = 50;
const DEAD_LINE_MSG = 'job dead';
const PAYLOAD_SENTINEL = 'p-sentinel-9c1e';

const malformedError = (id: string, detail: string): string =>
  `claim: job ${id} has a malformed payload: ${detail}`;

type Line = Record<string, unknown>;
type Capture = { logger: Logger; lines: () => Line[]; raw: () => string };

let tdb: TestDatabase;
let clock: FakeClock;
let logs: Capture;
const hookCalls: Array<{
  job: DeadJobInfo;
  now: Date;
  statusInTx: string;
  deadCountsInHook: { max_attempts: number; malformed_payload: number };
  errorLinesInHook: number;
}> = [];

function isRecord(v: unknown): v is Line {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

// Plain pino without redaction, so a payload leak in claim's error line is not masked.
function capture(): Capture {
  const chunks: string[] = [];
  const destination = new Writable({
    write(chunk: Buffer, _enc, cb: () => void) {
      chunks.push(chunk.toString('utf8'));
      cb();
    },
  });
  const raw = (): string => chunks.join('');
  const lines = (): Line[] =>
    raw()
      .split('\n')
      .filter((l) => l !== '')
      .map((l) => {
        const parsed: unknown = JSON.parse(l);
        if (!isRecord(parsed)) throw new Error(`log line is not a JSON object: ${l}`);
        return parsed;
      });
  return { logger: pino({ level: 'debug' }, destination), lines, raw };
}

async function deadCount(kind: string, reason: string): Promise<number> {
  const { values } = await metrics.jobsDeadTotal.get();
  return values.find((v) => v.labels.kind === kind && v.labels.reason === reason)?.value ?? 0;
}

function errorLines(jobId: string): Line[] {
  return logs.lines().filter((l) => l['level'] === PINO_ERROR && l['job_id'] === jobId);
}

function expectOneDeadLine(
  jobId: string,
  want: { job_kind: string; dedupe_key: string; reason: string; run_id?: string },
): void {
  const lines = errorLines(jobId);
  expect(lines).toHaveLength(1);
  const line = required(lines[0], `the dead line for ${jobId}`);
  expect(line).toMatchObject({ level: PINO_ERROR, msg: DEAD_LINE_MSG, job_id: jobId, ...want });
  // run_id appears only when the envelope has one.
  expect(Object.hasOwn(line, 'run_id')).toBe(want.run_id !== undefined);
}

const recordingHook: OnDeadHook = async (tx, job, now) => {
  const row = await sqlOf(tx)
    .selectFrom('jobs')
    .select('status')
    .where('id', '=', job.id)
    .executeTakeFirstOrThrow();
  const deadCountsInHook = {
    max_attempts: await deadCount(job.kind, 'max_attempts'),
    malformed_payload: await deadCount(job.kind, 'malformed_payload'),
  };
  // Still inside the claim transaction, so a dead line here would precede the commit.
  const errorLinesInHook = errorLines(job.id).length;
  hookCalls.push({ job, now, statusInTx: row.status, deadCountsInHook, errorLinesInHook });
};

beforeAll(async () => {
  tdb = await startTestDatabase();
  registerOnDead(testDeadHooks, 'subscription_check', recordingHook);
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
  hookCalls.length = 0;
  clock = new FakeClock(T0);
  logs = capture();
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

function claimAt(
  now: Date,
  opts: { limit?: number; leaseMs?: number; db?: Db } = {},
): Promise<ClaimedJob[]> {
  return claim(opts.db ?? tdb.db, {
    hooks: testDeadHooks,
    now,
    limit: opts.limit ?? 50,
    leaseMs: opts.leaseMs ?? LEASE_MS,
    log: logs.logger,
  });
}

function ids(jobs: readonly ClaimedJob[]): string[] {
  return jobs.map((j) => j.id).toSorted();
}

type Seed = {
  kind: JobKind;
  status?: 'queued' | 'running';
  accountId?: string | null;
  payload?: unknown;
  payloadV?: number;
  attempts?: number;
  runAt?: Date;
  leaseUntil?: Date;
};

async function seedJob(s: Seed): Promise<{ id: string; leaseToken: string | null }> {
  const id = randomUUID();
  const running = s.status === 'running';
  const leaseToken = running ? randomUUID() : null;
  const spec = KIND_SPECS[s.kind];
  const payload =
    s.payload === undefined ? { envelope: { accountId: ACCT_A }, body: { n: 1 } } : s.payload;
  await tdb.sql
    .insertInto('jobs')
    .values({
      id,
      kind: s.kind,
      payload: sql<Json>`CAST(${JSON.stringify(payload)} AS jsonb)`,
      payload_v: s.payloadV ?? 1,
      account_id: s.accountId === undefined ? ACCT_A : s.accountId,
      first_released_at: null,
      priority: spec.priority,
      run_at: s.runAt ?? PAST,
      attempts: s.attempts ?? (running ? 1 : 0),
      max_attempts: spec.maxAttempts,
      status: s.status ?? 'queued',
      attempt_started: running,
      lease_token: leaseToken,
      lease_until: running ? (s.leaseUntil ?? EXPIRED_LEASE) : null,
      dedupe_key: `seed:${id}`,
      last_error: null,
      created_at: PAST,
      finished_at: null,
    })
    .execute();
  return { id, leaseToken };
}

function jobRow(id: string) {
  return tdb.sql.selectFrom('jobs').selectAll().where('id', '=', id).executeTakeFirstOrThrow();
}

async function withinDeadline<T>(p: Promise<T>, what: string): Promise<T> {
  const ac = new AbortController();
  const timeout = delay(BLOCK_DEADLINE_MS, undefined, { signal: ac.signal }).then(() => {
    throw new Error(`${what} did not finish within ${String(BLOCK_DEADLINE_MS)} ms`);
  });
  void timeout.catch(() => undefined);
  try {
    return await Promise.race([p, timeout]);
  } finally {
    ac.abort();
  }
}

describe(`${ADR_0001_CLAIM}`, () => {
  it('two claims in parallel over one queued job: exactly one gets it', async () => {
    for (let round = 0; round < 10; round++) {
      const { id } = await seedJob({ kind: 'process_inbox' });

      const [a, b] = await Promise.all([claimAt(T0), claimAt(T0)]);

      expect([...a, ...b].map((j) => j.id)).toEqual([id]);
    }
  });

  it('five parallel workers over twenty queued jobs claim each job exactly once', async () => {
    const seeded = await Promise.all(
      Array.from({ length: 20 }, () => seedJob({ kind: 'process_inbox' })),
    );

    const batches = await Promise.all(Array.from({ length: 5 }, () => claimAt(T0, { limit: 10 })));

    const claimed = batches.flat().map((j) => j.id);
    expect(claimed).toHaveLength(20);
    expect(claimed.toSorted()).toEqual(seeded.map((s) => s.id).toSorted());
  });

  it('a claim skips a job locked by another transaction instead of waiting on it', async () => {
    const locked = await seedJob({ kind: 'process_inbox' });
    const free = await seedJob({ kind: 'process_inbox' });

    const got = await inTx(async (tx) => {
      await sqlOf(tx)
        .selectFrom('jobs')
        .select('id')
        .where('id', '=', locked.id)
        .forUpdate()
        .execute();
      return withinDeadline(claimAt(T0), 'claim next to a locked row');
    });

    expect(ids(got)).toEqual([free.id]);
    expect((await jobRow(locked.id)).status).toBe('queued');
  });

  it('reclaiming a reservation preserves the charged attempts and creates a fresh lease', async () => {
    const { id } = await seedJob({ kind: 'process_inbox' });
    const first = required((await claimAt(clock.now()))[0], 'the first claim');
    expect(first).toMatchObject({ id, attempts: 0 });
    expect(
      await inTx((tx) =>
        activate(tx, { id, leaseToken: first.leaseToken }, clock, new AbortController().signal),
      ),
    ).toEqual({
      status: 'activated',
      attempts: 1,
    });

    clock.advance(LEASE_MS);
    // lease_until < now is strict, so a lease ending exactly now is still held.
    expect(await claimAt(clock.now())).toEqual([]);

    clock.advance(1);
    const reclaimNow = clock.now();
    const again = await claimAt(reclaimNow);

    expect(again).toHaveLength(1);
    const second = required(again[0], 'the reclaim');
    expect(second.id).toBe(id);
    expect(second.attempts).toBe(1);
    expect(second.leaseToken).toMatch(UUID_RE);
    expect(second.leaseToken).not.toBe(first.leaseToken);
    expect(second.leaseUntil).toEqual(new Date(reclaimNow.getTime() + LEASE_MS));
    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      attempts: 1,
      lease_token: second.leaseToken,
      lease_until: second.leaseUntil,
    });
  });

  it('a crash loop on subscription_check (max_attempts 3) reaches dead with reason max_attempts at the reclaim where attempts = 3', async () => {
    expect(KIND_SPECS.subscription_check.maxAttempts).toBe(3);
    const { id } = await seedJob({
      kind: 'subscription_check',
      payload: { envelope: { accountId: ACCT_A }, body: { accountId: ACCT_A } },
    });
    const tokens: string[] = [];
    for (const attempts of [1, 2, 3]) {
      const got = await claimAt(clock.now());
      expect(got).toHaveLength(1);
      const job = required(got[0], `claim ${String(attempts)}`);
      expect(job).toMatchObject({ id, attempts: attempts - 1 });
      expect(
        await inTx((tx) =>
          activate(tx, { id, leaseToken: job.leaseToken }, clock, new AbortController().signal),
        ),
      ).toEqual({
        status: 'activated',
        attempts,
      });
      tokens.push(job.leaseToken);
      clock.advance(LEASE_MS + 1);
    }
    expect(new Set(tokens).size).toBe(3);
    const before = await deadCount('subscription_check', 'max_attempts');
    const deadAt = clock.now();

    const got = await claimAt(deadAt);

    expect(got).toEqual([]);
    // The exhausted reclaim does not take a fourth attempt, so the row stores the budget it used.
    expect(await jobRow(id)).toMatchObject({
      status: 'dead',
      attempts: 3,
      last_error: LEASE_EXHAUSTED,
      finished_at: deadAt,
      lease_token: null,
      lease_until: null,
    });
    expect(hookCalls).toHaveLength(1);
    const call = required(hookCalls[0], 'the onDead call');
    expect(call.job).toMatchObject({ id, kind: 'subscription_check', lastError: LEASE_EXHAUSTED });
    expect(call.now).toEqual(deadAt);
    // The hook saw its own uncommitted dead mark: it ran inside the claim's marking transaction.
    expect(call.statusInTx).toBe('dead');
    // The counter and the dead line come after commit, so neither existed while the hook ran.
    expect(call.deadCountsInHook.max_attempts).toBe(before);
    expect(call.errorLinesInHook).toBe(0);
    expect(await deadCount('subscription_check', 'max_attempts')).toBe(before + 1);
    expectOneDeadLine(id, {
      job_kind: 'subscription_check',
      dedupe_key: `seed:${id}`,
      reason: 'max_attempts',
    });

    clock.advance(LEASE_MS + 1);
    expect(await claimAt(clock.now())).toEqual([]);
    expect(hookCalls).toHaveLength(1);
    expect(await deadCount('subscription_check', 'max_attempts')).toBe(before + 1);
    expect(errorLines(id)).toHaveLength(1);
  });

  it('claims in ORDER BY priority, run_at and only jobs with run_at <= now', async () => {
    const sweep = await seedJob({ kind: 'retention_sweep', runAt: new Date(T0.getTime() - 3_000) });
    const inboxLate = await seedJob({
      kind: 'process_inbox',
      runAt: new Date(T0.getTime() - 1_000),
    });
    const inboxEarly = await seedJob({
      kind: 'process_inbox',
      runAt: new Date(T0.getTime() - 2_000),
    });
    const timeout = await seedJob({ kind: 'wait_timeout', runAt: new Date(T0.getTime() - 5_000) });
    const inboxNow = await seedJob({ kind: 'process_inbox', runAt: T0 });
    const future = await seedJob({ kind: 'process_inbox', runAt: new Date(T0.getTime() + 1) });

    const order: string[] = [];
    for (let i = 0; i < 6; i++) {
      const got = await claimAt(T0, { limit: 1 });
      expect(got.length).toBeLessThanOrEqual(1);
      if (got[0] !== undefined) order.push(got[0].id);
    }

    expect(order).toEqual([inboxEarly.id, inboxLate.id, inboxNow.id, timeout.id, sweep.id]);
    expect((await jobRow(future.id)).status).toBe('queued');
  });

  it('an expired lease competes with queued jobs by priority, and the limit covers both branches', async () => {
    const reclaimable = await seedJob({ kind: 'process_inbox', status: 'running' });
    const queuedSweep = await seedJob({
      kind: 'retention_sweep',
      runAt: new Date(T0.getTime() - 60_000),
    });

    const first = await claimAt(T0, { limit: 1 });

    expect(ids(first)).toEqual([reclaimable.id]);
    expect(required(first[0], 'the reclaim').attempts).toBe(1);
    expect((await jobRow(queuedSweep.id)).status).toBe('queued');

    const reclaimed: string[] = [];
    const timeouts: string[] = [];
    for (let i = 0; i < 3; i++) {
      reclaimed.push((await seedJob({ kind: 'process_inbox', status: 'running' })).id);
      const runAt = new Date(PAST.getTime() + i * 1_000);
      timeouts.push((await seedJob({ kind: 'wait_timeout', runAt })).id);
    }
    const batch = await claimAt(T0, { limit: 4 });

    // Priority 0 reclaims first, then the earliest priority-1 queued job; the sweep (3) waits.
    expect(ids(batch)).toEqual(
      [...reclaimed, required(timeouts[0], 'the first timeout')].toSorted(),
    );
    expect((await jobRow(queuedSweep.id)).status).toBe('queued');
  });

  it('a running job whose lease has not expired is never claimed', async () => {
    const held = await seedJob({
      kind: 'process_inbox',
      status: 'running',
      leaseUntil: new Date(T0.getTime() + 1),
    });

    expect(await claimAt(T0)).toEqual([]);
    expect(await jobRow(held.id)).toMatchObject({
      status: 'running',
      lease_token: held.leaseToken,
      attempts: 1,
    });
  });

  const INVALID_PARAMS: Array<{
    what: string;
    patch: { limit?: number; leaseMs?: number; now?: Date };
    message: RegExp;
  }> = [
    { what: 'limit 0', patch: { limit: 0 }, message: /limit must be/ },
    { what: 'a fractional limit', patch: { limit: 1.5 }, message: /limit must be/ },
    { what: 'leaseMs 0', patch: { leaseMs: 0 }, message: /leaseMs must be/ },
    { what: 'a NaN leaseMs', patch: { leaseMs: Number.NaN }, message: /leaseMs must be/ },
    { what: 'an invalid now', patch: { now: new Date('x') }, message: /now must be a valid Date/ },
  ];

  it.each(INVALID_PARAMS)(
    'rejects $what with a RangeError and claims nothing',
    async ({ patch, message }) => {
      const { id } = await seedJob({ kind: 'process_inbox' });

      const attempt = claim(tdb.db, {
        hooks: testDeadHooks,
        now: T0,
        limit: 10,
        leaseMs: LEASE_MS,
        log: logs.logger,
        ...patch,
      });

      await expect(attempt).rejects.toThrow(RangeError);
      await expect(attempt).rejects.toThrow(message);
      expect(await jobRow(id)).toMatchObject({ status: 'queued', attempts: 0 });
    },
  );
});

describe(`${ADR_0001_DEAD_LINE}`, () => {
  const INBOX_MAX = KIND_SPECS.process_inbox.maxAttempts;

  it('an exhausted reclaim logs one error line with kind, dedupe_key, run_id and reason after commit, never the payload', async () => {
    const { id } = await seedJob({
      kind: 'process_inbox',
      status: 'running',
      attempts: INBOX_MAX,
      payload: {
        envelope: { runId: 'r-dead-1', accountId: ACCT_A },
        body: { inboxEventId: PAYLOAD_SENTINEL },
      },
    });
    const before = await deadCount('process_inbox', 'max_attempts');

    expect(await claimAt(T0)).toEqual([]);

    expect(await jobRow(id)).toMatchObject({ status: 'dead', attempts: INBOX_MAX });
    expectOneDeadLine(id, {
      job_kind: 'process_inbox',
      dedupe_key: `seed:${id}`,
      run_id: 'r-dead-1',
      reason: 'max_attempts',
    });
    expect(logs.raw()).not.toContain(PAYLOAD_SENTINEL);
    expect(await deadCount('process_inbox', 'max_attempts')).toBe(before + 1);
  });

  it('a queued job at max_attempts is dead-marked without another reservation', async () => {
    const { id } = await seedJob({ kind: 'process_inbox', attempts: INBOX_MAX });
    const exhaustedBefore = await deadCount('process_inbox', 'max_attempts');
    const malformedBefore = await deadCount('process_inbox', 'malformed_payload');

    expect(await claimAt(T0)).toEqual([]);
    expect(await jobRow(id)).toMatchObject({ status: 'dead', attempts: INBOX_MAX });
    expectOneDeadLine(id, {
      job_kind: 'process_inbox',
      dedupe_key: `seed:${id}`,
      reason: 'max_attempts',
    });
    expect(await deadCount('process_inbox', 'max_attempts')).toBe(exhaustedBefore + 1);
    expect(await deadCount('process_inbox', 'malformed_payload')).toBe(malformedBefore);
  });

  it('a claim whose transaction rolls back after a dead mark logs no dead line and counts nothing', async () => {
    const { id, leaseToken } = await seedJob({
      kind: 'process_inbox',
      status: 'running',
      attempts: INBOX_MAX,
    });
    const before = await deadCount('process_inbox', 'max_attempts');
    // A deferred trigger fails the COMMIT itself, after markDead's savepoint was released.
    await tdb.pool.query(`
      CREATE FUNCTION claim_test_fail_dead() RETURNS trigger LANGUAGE plpgsql
      AS $$BEGIN RAISE EXCEPTION 'forced commit failure'; END$$`);
    try {
      await tdb.pool.query(`
        CREATE CONSTRAINT TRIGGER claim_test_fail_dead AFTER UPDATE ON jobs
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status = 'dead')
        EXECUTE FUNCTION claim_test_fail_dead()`);

      await expect(claimAt(T0)).rejects.toThrow(/forced commit failure/);

      expect(await jobRow(id)).toMatchObject({
        status: 'running',
        attempts: INBOX_MAX,
        lease_token: leaseToken,
        last_error: null,
      });
      expect(errorLines(id)).toEqual([]);
      expect(await deadCount('process_inbox', 'max_attempts')).toBe(before);
    } finally {
      // reset() truncates but never drops triggers, so a leak would fail every later dead mark.
      await tdb.pool.query('DROP TRIGGER IF EXISTS claim_test_fail_dead ON jobs');
      await tdb.pool.query('DROP FUNCTION IF EXISTS claim_test_fail_dead()');
    }

    expect(await claimAt(T0)).toEqual([]);

    expect((await jobRow(id)).status).toBe('dead');
    expectOneDeadLine(id, {
      job_kind: 'process_inbox',
      dedupe_key: `seed:${id}`,
      reason: 'max_attempts',
    });
    expect(await deadCount('process_inbox', 'max_attempts')).toBe(before + 1);
  });
});

describe(`${ADR_0001_INDEX}`, () => {
  // The claim SQL lives inside claim.ts, so this test records the statements claim really sends
  // (a pool whose clients log query text) and EXPLAINs them; EXPLAIN without ANALYZE executes nothing.
  async function capturingDb(): Promise<{
    db: Db;
    statements: Array<{ text: string; values: unknown[] }>;
  }> {
    const statements: Array<{ text: string; values: unknown[] }> = [];
    const pool = new pg.Pool({ connectionString: tdb.url });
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
    return { db: createDb(pool), statements };
  }

  async function explain(text: string, values: unknown[]): Promise<string> {
    const { rows } = await tdb.pool.query<{ 'QUERY PLAN': string }>(`EXPLAIN ${text}`, values);
    return rows.map((r) => r['QUERY PLAN']).join('\n');
  }

  it('on a table with many done rows the reclaim branch uses jobs_lease_idx (and the queued branch jobs_claim_idx)', async () => {
    await sql`
      INSERT INTO jobs (id, kind, payload, payload_v, account_id, priority, run_at, attempts,
        max_attempts, status, created_at, finished_at)
      SELECT gen_random_uuid(), 'process_inbox', '{"envelope":{},"body":{}}'::jsonb, 1, NULL, 0,
        ${PAST}::timestamptz, 1, 10, 'done', ${PAST}::timestamptz, ${PAST}::timestamptz
      FROM generate_series(1, ${DONE_ROWS}::int)
    `.execute(tdb.sql);
    for (let i = 0; i < 3; i++) {
      await seedJob({ kind: 'process_inbox', status: 'running' });
      await seedJob({ kind: 'process_inbox' });
    }
    await sql`ANALYZE jobs`.execute(tdb.sql);

    // Fixture check: with these statistics the planner prefers the partial index for the reclaim shape.
    const shapePlan = await explain(
      `SELECT id FROM jobs WHERE status = 'running' AND lease_until < $1
       ORDER BY priority, run_at LIMIT 10 FOR UPDATE OF jobs SKIP LOCKED`,
      [T0],
    );
    expect(shapePlan).toContain('jobs_lease_idx');
    // Same statistics from the ANALYZE above, for the queued branch shape.
    const queuedPlan = await explain(
      `SELECT id FROM jobs WHERE status = 'queued' AND run_at <= $1
       ORDER BY priority, run_at LIMIT 10 FOR UPDATE OF jobs SKIP LOCKED`,
      [T0],
    );
    expect(queuedPlan).toContain('jobs_claim_idx');

    const { db, statements } = await capturingDb();
    try {
      const got = await claimAt(T0, { db, limit: 10 });
      expect(got).toHaveLength(6);
    } finally {
      await destroyDb(db);
    }

    const claimStatements = statements.filter((s) => /skip\s+locked/i.test(s.text));
    expect(claimStatements.length).toBeGreaterThan(0);
    const plans: string[] = [];
    for (const s of claimStatements) plans.push(await explain(s.text, s.values));
    const allPlans = plans.join('\n');
    expect(allPlans).toContain('jobs_lease_idx');
    expect(allPlans).toContain('jobs_claim_idx');
  });
});

describe(`${ADR_0001_PAUSE}`, () => {
  const ACTIVE = 'acct-active';
  const PAUSED = 'acct-paused';
  const ABUSE = 'acct-abuse';
  const REAUTH = 'acct-reauth';
  const OFFBOARDED = 'acct-offboarded';
  const PAUSE_ENDED = 'acct-pause-ended';
  const NO_ROW = 'acct-no-row';
  const PAUSE_END = new Date(T0.getTime() + HOUR_MS);

  beforeEach(async () => {
    await inTx(async (tx) => {
      for (const accountId of [ACTIVE, PAUSED, ABUSE, REAUTH, OFFBOARDED, PAUSE_ENDED]) {
        await upsertAccountOnPublish(tx, {
          id: randomUUID(),
          accountId,
          now: PAST,
          buckets: BUCKETS,
        });
      }
      await pauseAccountUntil(tx, { accountId: PAUSED, until: PAUSE_END, reason: 'test' });
      // sends_paused_until > now pauses, so a pause ending exactly now no longer does.
      await pauseAccountUntil(tx, { accountId: PAUSE_ENDED, until: T0, reason: 'test' });
      const gated = [
        await markAbuse(tx, { accountId: ABUSE, reason: 'test' }),
        await markReauthRequired(tx, { accountId: REAUTH, reason: 'test' }),
        (await offboard(tx, { accountId: OFFBOARDED })) !== null,
      ];
      if (gated.includes(false)) throw new Error(`account state setup failed: ${String(gated)}`);
    });
  });

  function seedFor(kind: JobKind, accountId: string | null) {
    return seedJob({
      kind,
      accountId,
      payload: { envelope: accountId === null ? {} : { accountId }, body: { n: 1 } },
    });
  }

  it('skips every send kind of a paused, paused_abuse or reauth_required account', async () => {
    const claimable: string[] = [];
    for (const kind of SEND_KINDS) {
      for (const accountId of [PAUSED, ABUSE, REAUTH]) await seedFor(kind, accountId);
      claimable.push((await seedFor(kind, ACTIVE)).id);
    }

    const got = await claimAt(T0);

    expect(ids(got)).toEqual(claimable.toSorted());
  });

  it('claims the send job of an offboarded account, of an account with no accounts row and of an account whose pause ended at now', async () => {
    const claimable: string[] = [];
    for (const accountId of [OFFBOARDED, NO_ROW, PAUSE_ENDED]) {
      claimable.push((await seedFor('send_prompt', accountId)).id);
    }

    const got = await claimAt(T0);

    expect(ids(got)).toEqual(claimable.toSorted());
  });

  it('a per-account pause or gate does not skip subscription_check or other non-send kinds', async () => {
    const claimable: string[] = [];
    for (const accountId of [PAUSED, ABUSE, REAUTH]) {
      for (const kind of ['subscription_check', 'process_inbox', 'wait_timeout'] as const) {
        claimable.push((await seedFor(kind, accountId)).id);
      }
    }

    const got = await claimAt(T0);

    expect(ids(got)).toEqual(claimable.toSorted());
  });

  it("while '*' is paused skips all send kinds and subscription_check, and claims them once the pause ends", async () => {
    await inTx((tx) => pauseAppUntil(tx, { until: PAUSE_END }));
    const held: string[] = [];
    for (const kind of SEND_KINDS) {
      held.push((await seedFor(kind, ACTIVE)).id);
      held.push((await seedFor(kind, NO_ROW)).id);
    }
    held.push((await seedFor('subscription_check', ACTIVE)).id);
    const inbox = await seedFor('process_inbox', ACTIVE);
    const sweep = await seedFor('retention_sweep', null);
    // A lease longer than the pause keeps the first batch from being reclaimed after the clock moves.
    const leaseMs = 2 * HOUR_MS;

    const during = await claimAt(T0, { leaseMs });

    expect(ids(during)).toEqual([inbox.id, sweep.id].toSorted());

    clock.set(PAUSE_END);
    const after = await claimAt(clock.now(), { leaseMs });

    expect(ids(after)).toEqual(held.toSorted());
  });

  // ADR-0001 states the pause filter for the claim as a whole, so it covers the reclaim branch too.
  it('an expired lease is not reclaimed for a paused send job, nor for subscription_check while * is paused', async () => {
    await seedJob({ kind: 'send_prompt', status: 'running', accountId: PAUSED });
    const pausedInbox = await seedJob({
      kind: 'process_inbox',
      status: 'running',
      accountId: PAUSED,
    });

    const perAccount = await claimAt(T0);

    expect(ids(perAccount)).toEqual([pausedInbox.id]);

    await inTx((tx) => pauseAppUntil(tx, { until: PAUSE_END }));
    await seedJob({ kind: 'subscription_check', status: 'running', accountId: ACTIVE });
    await seedJob({ kind: 'execute_step', status: 'running', accountId: ACTIVE });
    const activeInbox = await seedJob({
      kind: 'process_inbox',
      status: 'running',
      accountId: ACTIVE,
    });

    const appWide = await claimAt(T0);

    expect(ids(appWide)).toEqual([activeInbox.id]);
  });
});

describe(`${MALFORMED}`, () => {
  const NOT_AN_OBJECT = 'envelope is not an object';
  const body = { note: PAYLOAD_SENTINEL };
  const MALFORMED_CASES: Array<{
    status: 'queued' | 'running';
    attempts: number;
    what: string;
    payload: unknown;
    detail: string;
  }> = [
    {
      status: 'queued',
      attempts: 0,
      what: 'no envelope',
      payload: { body },
      detail: NOT_AN_OBJECT,
    },
    {
      status: 'queued',
      attempts: 0,
      what: 'a null envelope',
      payload: { envelope: null, body },
      detail: NOT_AN_OBJECT,
    },
    {
      status: 'queued',
      attempts: 0,
      what: 'an array envelope',
      payload: { envelope: [], body },
      detail: NOT_AN_OBJECT,
    },
    {
      status: 'queued',
      attempts: 0,
      what: 'a numeric runId',
      payload: { envelope: { runId: 7 }, body },
      detail: 'envelope.runId is not a string',
    },
    {
      status: 'queued',
      attempts: 0,
      what: 'a numeric waitId',
      payload: { envelope: { waitId: 3 }, body },
      detail: 'envelope.waitId is not a string',
    },
    {
      status: 'queued',
      attempts: 0,
      what: 'a numeric accountId',
      payload: { envelope: { accountId: 1 }, body },
      detail: 'envelope.accountId is not a string',
    },
    {
      status: 'running',
      attempts: 1,
      what: 'no envelope',
      payload: { body },
      detail: NOT_AN_OBJECT,
    },
    {
      status: 'queued',
      attempts: 0,
      what: 'no body',
      payload: { envelope: { note: PAYLOAD_SENTINEL } },
      detail: 'expected an object with envelope and body',
    },
  ];

  it.each(MALFORMED_CASES)(
    'a $status row with $what ends dead with malformed_payload and the valid sibling is still claimed',
    async ({ status, attempts, payload, detail }) => {
      // A running row has an expired lease by default, so it is reached through the reclaim branch.
      const { id } = await seedJob({ kind: 'process_inbox', status, payload });
      const sibling = await seedJob({ kind: 'process_inbox' });
      const before = await deadCount('process_inbox', 'malformed_payload');

      const got = await claimAt(T0);

      expect(ids(got)).toEqual([sibling.id]);
      expect(await jobRow(sibling.id)).toMatchObject({
        status: 'running',
        lease_token: required(got[0], 'the sibling').leaseToken,
      });
      // Malformed payloads are dead-lettered before activation and retain prior attempts.
      const row = await jobRow(id);
      expect(row).toMatchObject({
        status: 'dead',
        attempts,
        last_error: malformedError(id, detail),
        finished_at: T0,
        lease_token: null,
        lease_until: null,
      });
      expect(row.last_error).not.toContain(PAYLOAD_SENTINEL);
      expect(await deadCount('process_inbox', 'malformed_payload')).toBe(before + 1);
      // The tolerant envelope drops a non-string runId, so no run_id reaches the line.
      expectOneDeadLine(id, {
        job_kind: 'process_inbox',
        dedupe_key: `seed:${id}`,
        reason: 'malformed_payload',
      });
      expect(logs.raw()).not.toContain(PAYLOAD_SENTINEL);
    },
  );

  it('a malformed row with a valid string runId still reports run_id in its dead line', async () => {
    const { id } = await seedJob({
      kind: 'process_inbox',
      payload: { envelope: { runId: 'r-malformed-1', accountId: 1 }, body },
    });
    const before = await deadCount('process_inbox', 'malformed_payload');

    expect(await claimAt(T0)).toEqual([]);

    expect(await jobRow(id)).toMatchObject({
      status: 'dead',
      attempts: 0,
      last_error: malformedError(id, 'envelope.accountId is not a string'),
    });
    expect(await deadCount('process_inbox', 'malformed_payload')).toBe(before + 1);
    expectOneDeadLine(id, {
      job_kind: 'process_inbox',
      dedupe_key: `seed:${id}`,
      run_id: 'r-malformed-1',
      reason: 'malformed_payload',
    });
    expect(logs.raw()).not.toContain(PAYLOAD_SENTINEL);
  });

  it('a malformed subscription_check runs its onDead hook in the claim transaction with the tolerant envelope', async () => {
    const { id } = await seedJob({
      kind: 'subscription_check',
      payload: { envelope: { runId: 7, accountId: ACCT_A }, body: { accountId: ACCT_A } },
    });
    const before = await deadCount('subscription_check', 'malformed_payload');

    expect(await claimAt(T0)).toEqual([]);

    expect(hookCalls).toHaveLength(1);
    const call = required(hookCalls[0], 'the onDead call');
    expect(call.job).toMatchObject({
      id,
      kind: 'subscription_check',
      lastError: malformedError(id, 'envelope.runId is not a string'),
    });
    expect(call.job.envelope).toStrictEqual({ accountId: ACCT_A });
    expect(call.statusInTx).toBe('dead');
    expect(call.deadCountsInHook.malformed_payload).toBe(before);
    expect(call.errorLinesInHook).toBe(0);
    expect(await deadCount('subscription_check', 'malformed_payload')).toBe(before + 1);
    expectOneDeadLine(id, {
      job_kind: 'subscription_check',
      dedupe_key: `seed:${id}`,
      reason: 'malformed_payload',
    });
  });

  it('a hookless send kind with a malformed payload stays running, logs one error line without the payload and the batch returns the rest', async () => {
    // send_prompt never gets an onDead hook in this file, and acct-a has no accounts row to pause it.
    const { id } = await seedJob({
      kind: 'send_prompt',
      payload: { body: { waitId: PAYLOAD_SENTINEL } },
    });
    const inbox = await seedJob({ kind: 'process_inbox' });
    const before = await deadCount('send_prompt', 'malformed_payload');

    const got = await claimAt(T0);

    expect(ids(got)).toEqual([inbox.id]);
    const row = await jobRow(id);
    expect(row).toMatchObject({
      status: 'running',
      attempts: 0,
      last_error: null,
      finished_at: null,
    });
    expect(row.lease_token).toMatch(UUID_RE);
    const lines = errorLines(id);
    expect(lines).toHaveLength(1);
    const line = required(lines[0], 'the markDead failure line');
    expect(line).toMatchObject({
      job_id: id,
      job_kind: 'send_prompt',
      reason: 'malformed_payload',
    });
    expect(line['msg']).not.toBe(DEAD_LINE_MSG);
    expect(logs.raw()).not.toContain(PAYLOAD_SENTINEL);
    expect(await deadCount('send_prompt', 'malformed_payload')).toBe(before);
  });

  it('a row both malformed and exhausted ends dead with malformed_payload, not max_attempts', async () => {
    const max = KIND_SPECS.process_inbox.maxAttempts;
    const { id } = await seedJob({
      kind: 'process_inbox',
      status: 'running',
      attempts: max,
      payload: { body: {} },
    });
    const malformedBefore = await deadCount('process_inbox', 'malformed_payload');
    const exhaustedBefore = await deadCount('process_inbox', 'max_attempts');

    expect(await claimAt(T0)).toEqual([]);

    expect(await jobRow(id)).toMatchObject({
      status: 'dead',
      attempts: max,
      last_error: malformedError(id, NOT_AN_OBJECT),
    });
    expect(await deadCount('process_inbox', 'malformed_payload')).toBe(malformedBefore + 1);
    expect(await deadCount('process_inbox', 'max_attempts')).toBe(exhaustedBefore);
    expectOneDeadLine(id, {
      job_kind: 'process_inbox',
      dedupe_key: `seed:${id}`,
      reason: 'malformed_payload',
    });
  });
});

describe(`${CARRIES}`, () => {
  it('returns a reservation with unchanged attempts, a fresh lease token and leaseUntil = now + leaseMs', async () => {
    const runAt = new Date(T0.getTime() - 1_000);
    const createdAt = new Date(T0.getTime() - 2_000);
    const firstReleasedAt = new Date(T0.getTime() - 60_000);
    const enqueued = await inTx((tx) =>
      enqueue(tx, {
        kind: 'execute_step',
        body: { runId: 'r-1', cursorSeq: 0 },
        dedupeKey: stepKey('r-1', 0),
        accountId: ACCT_A,
        runAt,
        now: createdAt,
        envelope: { runId: 'r-1', accountId: ACCT_A },
      }),
    );
    if (enqueued.status !== 'enqueued')
      throw new Error(`expected enqueued, got ${enqueued.status}`);
    const id = enqueued.id;
    await tdb.sql
      .updateTable('jobs')
      .set({ first_released_at: firstReleasedAt })
      .where('id', '=', id)
      .execute();

    const got = await claimAt(T0);

    expect(got).toHaveLength(1);
    const job = required(got[0], 'the claimed job');
    expect(job.leaseToken).toMatch(UUID_RE);
    expect(job).toStrictEqual({
      id,
      kind: 'execute_step',
      body: { runId: 'r-1', cursorSeq: 0 },
      payloadV: KIND_SPECS.execute_step.currentPayloadV,
      envelope: { runId: 'r-1', accountId: ACCT_A },
      accountId: ACCT_A,
      attempts: 0,
      maxAttempts: KIND_SPECS.execute_step.maxAttempts,
      leaseToken: job.leaseToken,
      leaseUntil: new Date(T0.getTime() + LEASE_MS),
      dedupeKey: stepKey('r-1', 0),
      firstReleasedAt,
      runAt,
      createdAt,
    });
    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      attempts: 0,
      lease_token: job.leaseToken,
      lease_until: job.leaseUntil,
    });
  });

  it('payloadV and an empty envelope come from the row, even for an unknown payload version', async () => {
    const { id } = await seedJob({
      kind: 'process_inbox',
      accountId: null,
      payloadV: 7,
      payload: { envelope: {}, body: 'opaque' },
    });

    const job = required((await claimAt(T0))[0], 'the claimed job');

    expect(job).toMatchObject({
      id,
      payloadV: 7,
      body: 'opaque',
      accountId: null,
      dedupeKey: `seed:${id}`,
    });
    expect(job.envelope).toStrictEqual({});
  });
});

describe(`${NO_HOOK}`, () => {
  it('logs one error line per hookless exhausted job without the payload, keeps them running and returns the rest of the batch', async () => {
    const BODY_SENTINEL = 'w-body-sentinel-7f3a';
    const exhaustedKinds = ['send_prompt', 'send_retry_prompt'] as const;
    const exhausted: Array<{ id: string; kind: JobKind }> = [];
    for (const kind of exhaustedKinds) {
      // Neither kind ever gets an onDead hook in this file, so markDead throws for both.
      const { id } = await seedJob({
        kind,
        status: 'running',
        attempts: KIND_SPECS[kind].maxAttempts,
        payload: { envelope: { accountId: ACCT_A }, body: { waitId: BODY_SENTINEL } },
      });
      exhausted.push({ id, kind });
    }
    // Claimable jobs sort before (priority 0), level with (2, later run_at) and after (3) the
    // exhausted ones, so a claim that stops at the first failed mark loses some of them.
    const inbox = await seedJob({ kind: 'process_inbox' });
    const prompt = await seedJob({ kind: 'send_prompt', runAt: new Date(T0.getTime() - 1_000) });
    const sweep = await seedJob({ kind: 'retention_sweep', accountId: null });
    const before = await Promise.all(exhaustedKinds.map((k) => deadCount(k, 'max_attempts')));

    const got = await claimAt(T0);

    expect(ids(got)).toEqual([inbox.id, prompt.id, sweep.id].toSorted());
    for (const job of got) {
      expect(await jobRow(job.id)).toMatchObject({
        status: 'running',
        lease_token: job.leaseToken,
      });
    }
    const errorJson = logs
      .lines()
      .filter((l) => l['level'] === PINO_ERROR)
      .map((l) => JSON.stringify(l));
    for (const { id, kind } of exhausted) {
      // The exhausted reclaim keeps attempts at the budget instead of taking one more.
      expect(await jobRow(id)).toMatchObject({
        status: 'running',
        attempts: KIND_SPECS[kind].maxAttempts,
        last_error: null,
        finished_at: null,
      });
      const lines = errorJson.filter((l) => l.includes(id));
      expect(lines).toHaveLength(1);
      expect(required(lines[0], `the error line for ${id}`)).toContain(kind);
    }
    expect(logs.raw()).not.toContain(BODY_SENTINEL);
    const after = await Promise.all(exhaustedKinds.map((k) => deadCount(k, 'max_attempts')));
    expect(after).toEqual(before);
  });
});
