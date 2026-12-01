import { randomUUID } from 'node:crypto';
import { Writable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pg from 'pg';
import pino from 'pino';
import type { Logger, LoggerOptions } from 'pino';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { startStopwatch, type Clock } from '#clock/clock';
import { createDb, destroyDb, sqlOf, withTx, type Db, type Tx } from '#db/connection';
import type { Json } from '#db/types';
import { currentLogFields, type LogFields } from '#shared/log-context';
import { metrics } from '#shared/metrics';
import { JOB_KINDS, KIND_SPECS, type JobKind } from './kinds.ts';
import type { ClaimedJob, DeadJobInfo, FencedResult, JobEnvelope, JobLease } from './port.ts';
import { enqueue } from './enqueue.ts';
import { createOnDeadRegistry, listDead, registerOnDead } from './dead.ts';
import { complete } from './results.ts';
import { createRunner, type JobContext, type JobHandler, type RunnerDeps } from './runner.ts';

// The registry contains execute_step; send_retry_prompt remains unregistered.
const testDeadHooks = createOnDeadRegistry();

const ADR_0001_FENCING =
  'ADR-0001: "Fencing: a worker blocked past its lease cannot commit; only the reclaiming worker\'s result is recorded, the stale transaction rolls back and logs 0 rows. A heartbeat returning 0 rows aborts the job before any platform call."';
const ADR_0001_LEASE =
  'ADR-0001: "Lease: `lease >= adapter timeout + commit margin`. Defaults: adapter HTTP timeout 10 s, lease 60 s, heartbeat every 20 s for a running job."';
const ADR_0001_WALL_CAP =
  'ADR-0001: "A handler past 5 min wall time is aborted and its job is reclaimed."';
const ADR_0001_UNKNOWN =
  'ADR-0001: "Unknown `payload_v` or `kind` is released with +5 min and not dead; with `first_released_at` older than 24 h it goes `dead` with `unknown_payload_v` visible in `listDead`; a successful handling clears `first_released_at`. Previous-release fixtures run."';
const ADR_0001_FAIL =
  'ADR-0001: "`fail` keeps the attempt taken at claim, applies per-kind backoff or the explicit `runAt` (ambiguous sends, ADR-0005), and goes `dead` at `max_attempts`"';
const ADR_0001_DEAD_LINE =
  'ADR-0001: "a `dead` job logs an error line with `kind`, `dedupe_key` and `run_id` (if any)"';
const ADR_0001_POLL =
  'ADR-0001: "Poll loop: claim again immediately while a claim returns work; when idle, back off from 250 ms to 2 s."';
const ADR_0001_CLAIM_SECONDS = 'ADR-0001: "the claim loop records `jobs_claim_seconds`"';
const ADR_0004_CONCURRENCY = 'ADR-0004: "Worker send concurrency: at most 4 jobs per worker."';
const DESIGN_DRAIN =
  'Design: "worker: stop claiming, wait up to 25 s for running jobs, exit; unfinished jobs are reclaimed when their lease expires and take the ambiguous-send path if they were mid-send."';
const ADR_0006_LOG_CONTEXT =
  'ADR-0006: "An AsyncLocalStorage context is set by the jobs runner for each claimed job and by the Fastify request hook for each request, so run, job and account ids appear on every line."';
const ADR_0005_STALL =
  'ADR-0005: "A stall longer than the lease can still produce a second send; fencing keeps the database consistent, it cannot unsend."';

const T0 = new Date('2026-01-01T12:00:00.000Z');
const MINUTE_MS = 60_000;
const DAY_MS = 24 * 60 * MINUTE_MS;
const RELEASE_DELAY_MS = 5 * MINUTE_MS;
// ADR-0001 defaults; the real-time ones never fire inside a test unless a test shortens them.
const LEASE_MS = 60_000;
const HEARTBEAT_MS = 20_000;
const WALL_CAP_MS = 300_000;
const POLL_MIN_MS = 10;
const POLL_MAX_MS = 50;
const FAST_HEARTBEAT_MS = 20;
// ADR-0001's 3:1 lease-to-heartbeat ratio, scaled down to real milliseconds.
const FAULT_LEASE_MS = 3_000;
const FAULT_HEARTBEAT_MS = 1_000;
const FAULT_RENEW_DEADLINE_MS = FAULT_LEASE_MS - FAULT_HEARTBEAT_MS;
const FAULT_BEAT_BOUND_MS = FAULT_HEARTBEAT_MS / 2;
// Outlasts the per-beat bound, yet lands before the renewal deadline.
const FAULT_LATE_MS = FAULT_BEAT_BOUND_MS + 200;
const FAULT_WAIT_MS = 3 * FAULT_LEASE_MS;
// Timers may fire a few milliseconds early against the stopwatch.
const TIMER_JITTER_MS = 5;
const WAIT_DEADLINE_MS = 10_000;
const WAIT_STEP_MS = 5;
const ACCT_A = 'acct-a';
const PINO_WARN = 40;
const PINO_ERROR = 50;
const DEAD_LINE_MSG = 'job dead';
const UNKNOWN_PAYLOAD_V = 'unknown_payload_v';
const PAYLOAD_SENTINEL = 'p-sentinel-5b7d';
const UNKNOWN_KIND = 'retired_kind';
const HEARTBEAT_OUTAGE_TEXT = 'heartbeat outage injected by the test';
// The runner's observable log messages.
const RENEWAL_DEADLINE_MSG = 'lease renewal deadline passed; aborting the job';
const HEARTBEAT_FAILED_MSG = 'heartbeat failed';
const HEARTBEAT_TIMED_OUT_MSG = 'heartbeat timed out; retrying';
const HEARTBEAT_LOST_MSG = 'heartbeat found the job no longer held; aborting it';
// The reasons the runner aborts a job's signal with.
const DEADLINE_ABORT_REASON = 'lease renewal deadline';
const LEASE_LOST_ABORT_REASON = 'heartbeat lost the lease';
const HANDLER_THREW_MSG = 'job handler threw';
const DISPATCH_REJECTED_MSG = 'job dispatch rejected; the job is reclaimed after its lease';
// pg-protocol names every server error after its protocol message type.
const PG_ERROR_NAME = 'error';
// Covers the BEGIN and SET LOCAL round trips before the UPDATE, the cancel itself and polling.
const DB_CANCEL_MARGIN_MS = 250;
// The runner's fallbacks for a thrown value it cannot read.
const UNPRINTABLE_FAILURE = 'object: [unprintable]';
const UNKNOWN_ERROR_NAME = 'unknown';

// Stand-ins for payloads written by the previous release: every kind's v1 body.
const V1_FIXTURES: Record<JobKind, unknown> = {
  process_inbox: { inboxEventId: 'ev-1' },
  wait_timeout: { waitId: 'w-1' },
  reroute_unmatched: { waitId: 'w-1', aliasId: 'al-1' },
  execute_step: { runId: 'r-1', cursorSeq: 0 },
  send_prompt: { waitId: 'w-1' },
  send_retry_prompt: { waitId: 'w-1', invalidCount: 1 },
  cancel_runs: {
    automationVersionId: 'av-1',
    requestId: 'req-1',
    requestedAt: '2025-12-31T23:00:00Z',
  },
  subscription_check: { accountId: ACCT_A },
  retention_sweep: { day: '2025-12-31' },
};

type Runner = ReturnType<typeof createRunner>;
type Line = Record<string, unknown>;
type Capture = { logger: Logger; lines: () => Line[]; raw: () => string };

let tdb: TestDatabase;
let clock: FakeClock;
let logs: Capture;
const runners: Runner[] = [];
const openers: Array<() => void> = [];
const background: Array<Promise<unknown>> = [];
const hookCalls: Array<{ job: DeadJobInfo; statusInTx: string }> = [];

function isRecord(v: unknown): v is Line {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

// Plain pino without redaction, so a payload or message leak is not masked.
function capture(options: LoggerOptions = {}): Capture {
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
  return { logger: pino({ level: 'debug', ...options }, destination), lines, raw };
}

beforeAll(async () => {
  tdb = await startTestDatabase();
  registerOnDead(testDeadHooks, 'execute_step', async (tx, job) => {
    const row = await sqlOf(tx)
      .selectFrom('jobs')
      .select('status')
      .where('id', '=', job.id)
      .executeTakeFirstOrThrow();
    hookCalls.push({ job, statusInTx: row.status });
  });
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

// Stops every loop and blocked handler before the next test truncates the tables under them;
// once all are cleaned up, a drain or tracked background call that rejected fails the test.
afterEach(async () => {
  for (const open of openers.splice(0)) open();
  const settled = [
    ...(await Promise.allSettled(runners.splice(0).map((r) => r.drain(5_000, 1_000)))),
    ...(await Promise.allSettled(background.splice(0))),
  ];
  const rejected = settled.flatMap((r) => (r.status === 'rejected' ? [r.reason as unknown] : []));
  if (rejected.length > 0) {
    throw new AggregateError(
      rejected,
      `${String(rejected.length)} runner drain or background call(s) rejected`,
    );
  }
});

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

function at(base: Date, ms: number): Date {
  return new Date(base.getTime() + ms);
}

function runnerWith(
  handlers: RunnerDeps['handlers'],
  overrides: Partial<Omit<RunnerDeps, 'handlers'>> = {},
): Runner {
  const runner = createRunner({
    db: tdb.db,
    clock,
    log: logs.logger,
    handlers,
    hooks: testDeadHooks,
    concurrency: 4,
    leaseMs: LEASE_MS,
    heartbeatMs: HEARTBEAT_MS,
    wallCapMs: WALL_CAP_MS,
    pollMinMs: POLL_MIN_MS,
    pollMaxMs: POLL_MAX_MS,
    ...overrides,
  });
  runners.push(runner);
  return runner;
}

// afterEach reports a rejection; the side observer only keeps it from also going unhandled.
function track<T>(p: Promise<T>): Promise<T> {
  background.push(p);
  void p.catch(() => undefined);
  return p;
}

function gate(): { open: () => void; opened: Promise<void> } {
  const { promise, resolve } = Promise.withResolvers<void>();
  const open = (): void => resolve();
  openers.push(open);
  return { open, opened: promise };
}

function aborted(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) =>
    signal.addEventListener('abort', () => resolve(), { once: true }),
  );
}

async function until(
  cond: () => boolean | Promise<boolean>,
  what: string,
  deadlineMs = WAIT_DEADLINE_MS,
): Promise<void> {
  const sw = startStopwatch();
  while (!(await cond())) {
    if (sw.elapsedMs() > deadlineMs) {
      throw new Error(`timed out after ${String(deadlineMs)} ms waiting for ${what}`);
    }
    await delay(WAIT_STEP_MS);
  }
}

async function enqueueJob(
  kind: JobKind,
  opts: { body?: unknown; envelope?: JobEnvelope } = {},
): Promise<string> {
  const res = await withTx(tdb.db, (tx) =>
    enqueue(tx, {
      kind,
      body: opts.body ?? V1_FIXTURES[kind],
      payloadV: 1,
      dedupeKey: `test:${randomUUID()}`,
      accountId: ACCT_A,
      runAt: clock.now(),
      now: clock.now(),
      envelope: opts.envelope ?? { accountId: ACCT_A },
    }),
  );
  if (res.status !== 'enqueued') throw new Error(`expected enqueued, got ${res.status}`);
  return res.id;
}

// Test-only insert for rows enqueue refuses: unknown payload_v, a failing body, a broken envelope.
async function seedRaw(s: { kind: JobKind; payloadV: number; payload: unknown }): Promise<string> {
  const id = randomUUID();
  await tdb.sql
    .insertInto('jobs')
    .values({
      id,
      kind: s.kind,
      payload: sql<Json>`CAST(${JSON.stringify(s.payload)} AS jsonb)`,
      payload_v: s.payloadV,
      account_id: ACCT_A,
      first_released_at: null,
      priority: KIND_SPECS[s.kind].priority,
      run_at: clock.now(),
      attempts: 0,
      max_attempts: KIND_SPECS[s.kind].maxAttempts,
      status: 'queued',
      lease_token: null,
      lease_until: null,
      dedupe_key: `seed:${id}`,
      last_error: null,
      created_at: clock.now(),
      finished_at: null,
    })
    .execute();
  return id;
}

// Test-only setup: stands for earlier failed attempts without replaying them.
async function setAttempts(id: string, attempts: number): Promise<void> {
  await tdb.sql.updateTable('jobs').set({ attempts }).where('id', '=', id).execute();
}

// Stands for another worker reclaiming the job: the holder's token no longer matches.
async function stealLease(id: string): Promise<string> {
  const thief = randomUUID();
  await tdb.sql.updateTable('jobs').set({ lease_token: thief }).where('id', '=', id).execute();
  return thief;
}

function jobRow(id: string) {
  return tdb.sql.selectFrom('jobs').selectAll().where('id', '=', id).executeTakeFirstOrThrow();
}

function leaseOf(job: ClaimedJob): JobLease {
  return { id: job.id, leaseToken: job.leaseToken };
}

function completeJob(ctx: JobContext): Promise<FencedResult> {
  return withTx(tdb.db, (tx) => complete(tx, leaseOf(ctx.job), ctx.clock.now()));
}

const completing: JobHandler = async (ctx) => {
  await completeJob(ctx);
};

function only(kind: JobKind, handler: JobHandler): RunnerDeps['handlers'] {
  const handlers: RunnerDeps['handlers'] = {};
  handlers[kind] = handler;
  return handlers;
}

async function deadCount(kind: string, reason: string): Promise<number> {
  const { values } = await metrics.jobsDeadTotal.get();
  return values.find((v) => v.labels.kind === kind && v.labels.reason === reason)?.value ?? 0;
}

async function claimObservations(): Promise<{ count: number; sum: number }> {
  const { values } = await metrics.jobsClaimSeconds.get();
  const pick = (name: string): number => values.find((v) => v.metricName === name)?.value ?? 0;
  return { count: pick('jobs_claim_seconds_count'), sum: pick('jobs_claim_seconds_sum') };
}

function linesFor(jobId: string, level: number): Line[] {
  return logs.lines().filter((l) => l['level'] === level && l['job_id'] === jobId);
}

function deadLines(jobId: string): Line[] {
  return linesFor(jobId, PINO_ERROR).filter((l) => l['msg'] === DEAD_LINE_MSG);
}

function expectOneDeadLine(
  jobId: string,
  want: { job_kind: string; dedupe_key: string; reason: string; run_id?: string },
): void {
  const lines = deadLines(jobId);
  expect(lines).toHaveLength(1);
  const line = required(lines[0], `the dead line for ${jobId}`);
  expect(line).toMatchObject({ level: PINO_ERROR, job_id: jobId, ...want });
  // run_id appears only when the envelope has one.
  expect(Object.hasOwn(line, 'run_id')).toBe(want.run_id !== undefined);
}

class LeaseLost extends Error {}

// complete first, as the result transaction must, then a state write that only the holder keeps.
async function completeWithMarker(ctx: JobContext, marker: string): Promise<FencedResult> {
  try {
    return await withTx(tdb.db, async (tx: Tx) => {
      const result = await complete(tx, leaseOf(ctx.job), ctx.clock.now());
      await sqlOf(tx)
        .insertInto('contacts')
        .values({
          id: randomUUID(),
          platform: 'instagram',
          account_id: ACCT_A,
          igsid: marker,
          last_inbound_at: null,
        })
        .execute();
      if (result === 'lease_lost') throw new LeaseLost(`lease lost for ${ctx.job.id}`);
      return result;
    });
  } catch (err) {
    if (err instanceof LeaseLost) return 'lease_lost';
    throw err;
  }
}

async function markers(): Promise<string[]> {
  const rows = await tdb.sql.selectFrom('contacts').select('igsid').execute();
  return rows.map((r) => r.igsid).toSorted();
}

// A pool whose clients record when each claim statement is sent (monotonic stopwatch) and can
// fail it with a given error, standing in for a database outage during claim.
function claimRecordingDb(): {
  db: Db;
  claimTimesMs: number[];
  elapsedMs: () => number;
  failClaims: (err: Error | null) => void;
} {
  const claimTimesMs: number[] = [];
  const sw = startStopwatch();
  let failure: Error | null = null;
  const pool = new pg.Pool({ connectionString: tdb.url });
  pool.on('connect', (client) => {
    // client.query is a set of overloads; the wrapper only needs its (text, values) promise form.
    const query = client.query.bind(client) as unknown as (
      text: unknown,
      values?: unknown,
    ) => unknown;
    client.query = ((text: unknown, values?: unknown) => {
      if (typeof text === 'string' && /skip\s+locked/i.test(text)) {
        claimTimesMs.push(sw.elapsedMs());
        if (failure !== null) return Promise.reject(failure);
      }
      return query(text, values);
    }) as unknown as typeof client.query;
  });
  return {
    db: createDb(pool),
    claimTimesMs,
    elapsedMs: () => sw.elapsedMs(),
    failClaims: (err) => {
      failure = err;
    },
  };
}

function holdFirstClaimCommit(): {
  db: Db;
  waiting: Promise<void>;
  committed: Promise<void>;
  resume: () => void;
} {
  const hold = gate();
  const reached = Promise.withResolvers<void>();
  const committed = Promise.withResolvers<void>();
  let held = false;
  const pool = new pg.Pool({ connectionString: tdb.url });
  pool.on('connect', (client) => {
    let claiming = false;
    const query = client.query.bind(client) as unknown as (
      text: unknown,
      values?: unknown,
    ) => Promise<unknown>;
    client.query = ((text: unknown, values?: unknown): Promise<unknown> => {
      if (typeof text === 'string' && /skip\s+locked/i.test(text)) claiming = true;
      if (text === 'commit' && claiming && !held) {
        held = true;
        reached.resolve();
        return hold.opened
          .then(() => query(text, values))
          .then((result) => {
            committed.resolve();
            return result;
          });
      }
      if (text === 'commit' || text === 'rollback') claiming = false;
      return query(text, values);
    }) as unknown as typeof client.query;
  });
  return {
    db: createDb(pool),
    waiting: reached.promise,
    committed: committed.promise,
    resume: hold.open,
  };
}

function holdActivationCommit(): { db: Db; waiting: Promise<void>; resume: () => void } {
  const hold = gate();
  const reached = Promise.withResolvers<void>();
  const pool = new pg.Pool({ connectionString: tdb.url });
  pool.on('connect', (client) => {
    let activating = false;
    const query = client.query.bind(client) as unknown as (
      text: unknown,
      values?: unknown,
    ) => Promise<unknown>;
    client.query = ((text: unknown, values?: unknown): Promise<unknown> => {
      if (typeof text === 'string' && /^update "jobs" set "attempt_started"/i.test(text))
        activating = true;
      if (text === 'commit' && activating) {
        activating = false;
        reached.resolve();
        return hold.opened.then(() => query(text, values));
      }
      return query(text, values);
    }) as unknown as typeof client.query;
  });
  return { db: createDb(pool), waiting: reached.promise, resume: hold.open };
}

// Stops the loop before its pool goes away, so a failed wait is not buried under claim errors.
async function drainThenDestroy(runner: Runner, db: Db): Promise<void> {
  await runner.drain(5_000, 1_000);
  await destroyDb(db);
}

class ClaimOutageError extends Error {
  constructor() {
    super('claim outage injected by the test');
    this.name = 'ClaimOutageError';
  }
}

function gaps(times: readonly number[]): number[] {
  return times.slice(1).map((t, i) => t - required(times[i], `claim time ${String(i)}`));
}

type HeartbeatFault = 'pass' | 'reject' | 'hang' | 'late';
type HeartbeatFaultDb = {
  db: Db;
  beats: readonly HeartbeatFault[];
  releaseHangs: () => void;
};

// Heartbeats lock the current lease before sampling the clock or updating it.
const HEARTBEAT_SQL = /^select "lease_until" from "jobs" where .* for update/i;

class HeartbeatOutageError extends Error {
  constructor() {
    super(HEARTBEAT_OUTAGE_TEXT);
    this.name = 'HeartbeatOutageError';
  }
}

class HangReleasedError extends Error {
  constructor() {
    super('hung heartbeat released by the test');
    this.name = 'HangReleasedError';
  }
}

class ClockOutageError extends Error {
  constructor() {
    super('clock outage injected by the test');
    this.name = 'ClockOutageError';
  }
}

class LogSinkError extends Error {
  constructor() {
    super('log sink failure injected by the test');
    this.name = 'LogSinkError';
  }
}

class UnreadableFieldError extends Error {
  constructor() {
    super('unreadable error injected by the test');
    this.name = 'UnreadableFieldError';
  }
}

// Stands for a database outage, a stuck connection or a slow commit during heartbeats; a hung
// query must be released before the pool can end.
function heartbeatFaultDb(
  plan: (beat: number) => HeartbeatFault,
  lateGate?: Promise<void>,
): HeartbeatFaultDb {
  const beats: HeartbeatFault[] = [];
  const hung: Array<(err: Error) => void> = [];
  const pool = new pg.Pool({ connectionString: tdb.url });
  pool.on('connect', (client) => {
    // client.query is a set of overloads; the wrapper only needs its (text, values) promise form.
    const query = client.query.bind(client) as unknown as (
      text: unknown,
      values?: unknown,
    ) => Promise<unknown>;
    client.query = ((text: unknown, values?: unknown): Promise<unknown> => {
      if (typeof text !== 'string' || !HEARTBEAT_SQL.test(text)) return query(text, values);
      const fault = plan(beats.length);
      beats.push(fault);
      switch (fault) {
        case 'reject':
          return Promise.reject(new HeartbeatOutageError());
        case 'hang': {
          const { promise, reject } = Promise.withResolvers<never>();
          hung.push(reject);
          return promise;
        }
        case 'late':
          return (lateGate ?? delay(FAULT_LATE_MS)).then(() => query(text, values));
        case 'pass':
          return query(text, values);
      }
    }) as unknown as typeof client.query;
  });
  return {
    db: createDb(pool),
    beats,
    releaseHangs: () => {
      for (const reject of hung.splice(0)) reject(new HangReleasedError());
    },
  };
}

// Drain first so the runner ignores the released hangs; a hung client blocks pool.end().
async function faultCleanup(runner: Runner, faults: HeartbeatFaultDb): Promise<void> {
  try {
    await runner.drain(5_000, 1_000);
  } finally {
    try {
      faults.releaseHangs();
    } finally {
      await destroyDb(faults.db);
    }
  }
}

function messages(lines: readonly Line[], msg: string): Line[] {
  return lines.filter((l) => l['msg'] === msg);
}

// Each sample counts heartbeat queries waiting on a lock; a statement is one pid and query_start,
// and its wait is measured on the test's stopwatch because SQL clock reads are banned.
function lockedHeartbeatSampler(): { sample: () => Promise<number>; longestWaitMs: () => number } {
  const sw = startStopwatch();
  const firstSeen = new Map<string, number>();
  let longest = 0;
  return {
    sample: async () => {
      const { rows } = await sql<{ pid: number; query: string; query_start: Date | null }>`
        SELECT pid, query, query_start FROM pg_stat_activity
        WHERE datname = current_database() AND pid <> pg_backend_pid()
          AND state = 'active' AND wait_event_type = 'Lock'`.execute(tdb.sql);
      const blocked = rows.filter((r) => HEARTBEAT_SQL.test(r.query));
      const atMs = sw.elapsedMs();
      for (const r of blocked) {
        const key = `${String(r.pid)}:${String(r.query_start?.getTime())}`;
        const since = firstSeen.get(key) ?? atMs;
        firstSeen.set(key, since);
        longest = Math.max(longest, atMs - since);
      }
      return blocked.length;
    },
    longestWaitMs: () => longest,
  };
}

// Throws from a getter the runner reads when it reports a handler failure.
function unreadableError(field: 'name' | 'message'): Error {
  const err = new UnreadableFieldError();
  Object.defineProperty(err, field, {
    get(): never {
      throw new Error(`${field} getter failure injected by the test`);
    },
  });
  return err;
}

describe(`${ADR_0001_FENCING}`, () => {
  it('a worker blocked past its lease cannot commit: the reclaiming worker completes and the stale complete returns lease_lost', async () => {
    const id = await enqueueJob('process_inbox');
    const blocked = gate();
    let staleStarted = false;
    const staleResults: FencedResult[] = [];
    const stale = runnerWith({
      process_inbox: async (ctx) => {
        staleStarted = true;
        await blocked.opened;
        staleResults.push(await completeWithMarker(ctx, 'stale'));
      },
    });
    const staleRun = track(stale.runOnce());
    await until(() => staleStarted, 'the first handler to start');

    clock.advance(LEASE_MS + 1);
    const freshResults: FencedResult[] = [];
    const fresh = runnerWith({
      process_inbox: async (ctx) => {
        freshResults.push(await completeWithMarker(ctx, 'fresh'));
      },
    });
    expect(await fresh.runOnce()).toBe(1);
    blocked.open();
    await staleRun;

    expect(freshResults).toEqual(['ok']);
    expect(staleResults).toEqual(['lease_lost']);
    expect(await jobRow(id)).toMatchObject({
      status: 'done',
      attempts: 2,
      finished_at: clock.now(),
    });
    expect(await markers()).toEqual(['fresh']);
  });

  it('a heartbeat returning 0 rows aborts the job through its signal before the simulated platform call', async () => {
    const id = await enqueueJob('process_inbox');
    const stolen = gate();
    let signal: AbortSignal | undefined;
    let platformCalls = 0;
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          signal = ctx.signal;
          await stolen.opened;
          // Simulated work: the abort cancels the wait, otherwise the platform call comes at its end.
          await delay(3_000, undefined, { signal: ctx.signal }).catch((err: unknown) => {
            if (!ctx.signal.aborted) throw err;
          });
          if (ctx.signal.aborted) return;
          platformCalls += 1;
        },
      },
      { heartbeatMs: FAST_HEARTBEAT_MS },
    );
    const run = track(runner.runOnce());
    await until(() => signal !== undefined, 'the handler to start');

    // Heartbeats with the current token succeed and must not abort the job.
    await delay(FAST_HEARTBEAT_MS * 5);
    expect(required(signal, 'the job signal').aborted).toBe(false);

    await stealLease(id);
    stolen.open();
    await run;

    expect(required(signal, 'the job signal').aborted).toBe(true);
    expect(platformCalls).toBe(0);
  });
});

describe(`${ADR_0001_LEASE}`, () => {
  it('does not start a handler when claiming consumes the renewal window', async () => {
    const pool = new pg.Pool({ connectionString: tdb.url });
    pool.on('connect', (client) => {
      const query = client.query.bind(client) as unknown as (
        text: unknown,
        values?: unknown,
      ) => Promise<unknown>;
      client.query = ((text: unknown, values?: unknown): Promise<unknown> =>
        text === 'commit'
          ? delay(250).then(() => query(text, values))
          : query(text, values)) as unknown as typeof client.query;
    });
    const db = createDb(pool);
    let handled = false;
    const runner = runnerWith(
      {
        process_inbox: async () => {
          handled = true;
        },
      },
      { db, leaseMs: 300, heartbeatMs: 100 },
    );
    try {
      const id = await enqueueJob('process_inbox');
      expect(await runner.runOnce()).toBe(0);
      expect(handled).toBe(false);
      expect((await jobRow(id)).status).toBe('running');
    } finally {
      await runner.drain(5_000, 1_000);
      await destroyDb(db);
    }
  });

  it('does not renew after a delayed heartbeat transaction resumes after abort', async () => {
    const blocked = gate();
    let blockedCount = 0;
    let updates = 0;
    let commits = 0;
    let activationSetupSeen = false;
    const pool = new pg.Pool({ connectionString: tdb.url });
    pool.on('connect', (client) => {
      const query = client.query.bind(client) as unknown as (
        text: unknown,
        values?: unknown,
      ) => Promise<unknown>;
      client.query = ((text: unknown, values?: unknown): Promise<unknown> => {
        if (typeof text === 'string' && text.startsWith('SET LOCAL statement_timeout')) {
          if (!activationSetupSeen) {
            activationSetupSeen = true;
            return query(text, values);
          }
          blockedCount += 1;
          return blocked.opened.then(() => query(text, values));
        }
        if (typeof text === 'string' && HEARTBEAT_SQL.test(text)) updates += 1;
        if (text === 'commit') commits += 1;
        return query(text, values);
      }) as unknown as typeof client.query;
    });
    const db = createDb(pool);
    const runner = runnerWith(
      { process_inbox: async ({ signal }) => aborted(signal) },
      { db, concurrency: 1, leaseMs: 1_000, heartbeatMs: 50, wallCapMs: 200 },
    );
    try {
      const id = await enqueueJob('process_inbox');
      const run = track(runner.runOnce());
      await until(() => blockedCount > 0, 'heartbeat transaction setup to block');
      clock.advance(MINUTE_MS);
      await run;
      blocked.open();
      await until(() => commits >= 1 + blockedCount, 'delayed heartbeat transactions to finish');
      expect(updates).toBe(0);
      expect((await jobRow(id)).lease_until).toEqual(at(T0, 1_000));
    } finally {
      blocked.open();
      await runner.drain(5_000, 1_000);
      await destroyDb(db);
    }
  });

  it("a running job's heartbeat moves lease_until to the Clock's now + leaseMs", async () => {
    const id = await enqueueJob('process_inbox');
    const hold = gate();
    let started = false;
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          started = true;
          await hold.opened;
          await completeJob(ctx);
        },
      },
      { heartbeatMs: FAST_HEARTBEAT_MS },
    );
    const run = track(runner.runOnce());
    await until(() => started, 'the handler to start');

    clock.advance(45_000);
    const expected = at(clock.now(), LEASE_MS).getTime();
    await until(
      async () => (await jobRow(id)).lease_until?.getTime() === expected,
      'a heartbeat to extend the lease from the advanced clock',
    );
    hold.open();
    await run;

    expect((await jobRow(id)).status).toBe('done');
  });
});

describe(`${ADR_0005_STALL}`, () => {
  const faultTimings = { leaseMs: FAULT_LEASE_MS, heartbeatMs: FAULT_HEARTBEAT_MS };

  it('bounds stalled heartbeat transactions across successive jobs', async () => {
    let recovered = false;
    const finish = gate();
    const faults = heartbeatFaultDb(() => (recovered ? 'pass' : 'hang'));
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          if (!recovered) return aborted(ctx.signal);
          await finish.opened;
          await completeJob(ctx);
        },
      },
      { db: faults.db, concurrency: 1, ...faultTimings },
    );
    try {
      for (let i = 0; i < 3; i += 1) {
        await enqueueJob('process_inbox');
        expect(await runner.runOnce()).toBe(1);
      }
      expect(faults.beats).toHaveLength(2);
      recovered = true;
      faults.releaseHangs();
      await enqueueJob('process_inbox');
      const run = track(runner.runOnce());
      await until(() => faults.beats.includes('pass'), 'heartbeat capacity to recover');
      finish.open();
      expect(await run).toBe(1);
    } finally {
      finish.open();
      await faultCleanup(runner, faults);
    }
  });

  const ALWAYS_FAILING = [
    {
      what: 'reject',
      fault: 'reject',
      warnMsg: HEARTBEAT_FAILED_MSG,
      warnFields: { err_name: 'HeartbeatOutageError' },
    },
    { what: 'hang', fault: 'hang', warnMsg: HEARTBEAT_TIMED_OUT_MSG, warnFields: {} },
  ] as const;

  it.each(ALWAYS_FAILING)(
    'heartbeats that $what every time abort the job before its lease would expire, logged at error with the job id and kind',
    async ({ fault, warnMsg, warnFields }) => {
      const id = await enqueueJob('process_inbox');
      const faults = heartbeatFaultDb(() => fault);
      let signal: AbortSignal | undefined;
      let abortedAtMs: number | undefined;
      // Started before the runner's claim, so the abort time is never understated.
      const sw = startStopwatch();
      const runner = runnerWith(
        {
          process_inbox: async (ctx) => {
            signal = ctx.signal;
            await aborted(ctx.signal);
            abortedAtMs = sw.elapsedMs();
          },
        },
        { db: faults.db, ...faultTimings },
      );
      try {
        const run = track(runner.runOnce());
        await until(() => signal !== undefined, 'the handler to start');
        // A successful renewal changes lease_until without first expiring the lease.
        clock.advance(500);
        await until(
          () => abortedAtMs !== undefined,
          'the renewal deadline to abort the job',
          FAULT_WAIT_MS,
        );
        await run;
      } finally {
        await faultCleanup(runner, faults);
      }

      const abortedAt = required(abortedAtMs, 'the abort time');
      expect(abortedAt).toBeGreaterThanOrEqual(FAULT_RENEW_DEADLINE_MS - TIMER_JITTER_MS);
      expect(abortedAt).toBeLessThan(FAULT_LEASE_MS);
      // A retry went out before the deadline; for a hang that proves each beat is bounded.
      expect(faults.beats.length).toBeGreaterThanOrEqual(2);
      expect(required(signal, 'the job signal').reason).toMatchObject({
        message: DEADLINE_ABORT_REASON,
      });
      expect(messages(linesFor(id, PINO_ERROR), RENEWAL_DEADLINE_MSG)).toEqual([
        expect.objectContaining({ level: PINO_ERROR, job_id: id, job_kind: 'process_inbox' }),
      ]);
      const warns = messages(linesFor(id, PINO_WARN), warnMsg);
      expect(warns.length).toBeGreaterThanOrEqual(1);
      for (const line of warns) expect(line).toMatchObject(warnFields);
      expect(messages(linesFor(id, PINO_WARN), HEARTBEAT_LOST_MSG)).toEqual([]);
      expect(await jobRow(id)).toMatchObject({
        status: 'running',
        attempts: 1,
        lease_until: at(T0, FAULT_LEASE_MS),
      });
      expect(logs.raw()).not.toContain(HEARTBEAT_OUTAGE_TEXT);
    },
  );

  const ONE_FAILURE = [
    {
      what: 'a rejected',
      first: 'reject',
      warnMsg: HEARTBEAT_FAILED_MSG,
      warnFields: { err_name: 'HeartbeatOutageError' },
    },
    { what: 'a hung', first: 'hang', warnMsg: HEARTBEAT_TIMED_OUT_MSG, warnFields: {} },
  ] as const;

  it.each(ONE_FAILURE)(
    '$what heartbeat followed by a success counts as one failure: the job is not aborted and the next beat renews the lease',
    async ({ first, warnMsg, warnFields }) => {
      const id = await enqueueJob('process_inbox');
      const faults = heartbeatFaultDb((i) => (i === 0 ? first : 'pass'));
      const hold = gate();
      let signal: AbortSignal | undefined;
      let abortedWhileHeld: boolean | undefined;
      const runner = runnerWith(
        {
          process_inbox: async (ctx) => {
            signal = ctx.signal;
            await hold.opened;
            await completeJob(ctx);
          },
        },
        { db: faults.db, ...faultTimings },
      );
      try {
        const run = track(runner.runOnce());
        await until(() => signal !== undefined, 'the handler to start');
        clock.advance(500);
        const expected = at(clock.now(), FAULT_LEASE_MS).getTime();
        await until(
          async () => (await jobRow(id)).lease_until?.getTime() === expected,
          'a beat after the failure to renew the lease',
          FAULT_WAIT_MS,
        );
        // Runs past the claim-anchored renewal deadline, which only a renewal may push back.
        await until(
          () => faults.beats.length >= 4,
          'beats past the first renewal deadline',
          FAULT_WAIT_MS,
        );
        abortedWhileHeld = required(signal, 'the job signal').aborted;
        hold.open();
        await run;
      } finally {
        // A failed wait must not leave the handler holding drain for its full timeout.
        hold.open();
        await faultCleanup(runner, faults);
      }

      expect(abortedWhileHeld).toBe(false);
      expect(faults.beats[0]).toBe(first);
      expect(messages(linesFor(id, PINO_ERROR), RENEWAL_DEADLINE_MSG)).toEqual([]);
      expect(messages(linesFor(id, PINO_WARN), warnMsg)).toEqual([
        expect.objectContaining(warnFields),
      ]);
      expect((await jobRow(id)).status).toBe('done');
    },
  );

  it('a lease-lost answer that arrives after its beat timed out still aborts the job at once', async () => {
    const id = await enqueueJob('process_inbox');
    const late = gate();
    const faults = heartbeatFaultDb((i) => (i === 0 ? 'late' : 'hang'), late.opened);
    let signal: AbortSignal | undefined;
    let abortedAtMs: number | undefined;
    const sw = startStopwatch();
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          signal = ctx.signal;
          // The late beat's query runs only after this, so it finds the thief's token.
          await stealLease(ctx.job.id);
          await aborted(ctx.signal);
          abortedAtMs = sw.elapsedMs();
        },
      },
      { db: faults.db, ...faultTimings },
    );
    try {
      const run = track(runner.runOnce());
      await until(() => faults.beats.length >= 2, 'the timed-out heartbeat retry', FAULT_WAIT_MS);
      expect(messages(linesFor(id, PINO_WARN), HEARTBEAT_TIMED_OUT_MSG)).toHaveLength(1);
      late.open();
      await until(
        () => abortedAtMs !== undefined,
        'the late lease-lost answer to abort the job',
        FAULT_WAIT_MS,
      );
      await run;
    } finally {
      late.open();
      await faultCleanup(runner, faults);
    }

    // The bound must not swallow a definite lease-lost answer, or the job runs on until the deadline.
    expect(required(signal, 'the job signal').reason).toMatchObject({
      message: LEASE_LOST_ABORT_REASON,
    });
    expect(required(abortedAtMs, 'the abort time')).toBeLessThan(FAULT_RENEW_DEADLINE_MS);
    expect(faults.beats).toEqual(['late', 'hang']);
    expect(messages(linesFor(id, PINO_WARN), HEARTBEAT_TIMED_OUT_MSG)).toHaveLength(1);
    expect(messages(linesFor(id, PINO_WARN), HEARTBEAT_LOST_MSG)).toHaveLength(1);
    expect(messages(linesFor(id, PINO_ERROR), RENEWAL_DEADLINE_MSG)).toEqual([]);
  });

  it('a clock that throws while a heartbeat is sent counts as a failed beat and the renewal deadline still aborts the job', async () => {
    const id = await enqueueJob('process_inbox');
    let clockBroken = false;
    const breakingClock: Clock = {
      now: (): Date => {
        if (clockBroken) throw new ClockOutageError();
        return clock.now();
      },
    };
    let signal: AbortSignal | undefined;
    let abortedAtMs: number | undefined;
    const sw = startStopwatch();
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          signal = ctx.signal;
          // The claim has already read the clock; every beat from here on throws.
          clockBroken = true;
          await aborted(ctx.signal);
          // Only the beats should see the outage, not whatever the runner does after the abort.
          clockBroken = false;
          abortedAtMs = sw.elapsedMs();
        },
      },
      { clock: breakingClock, ...faultTimings },
    );
    try {
      const run = track(runner.runOnce());
      await until(() => signal !== undefined, 'the handler to start');
      clock.advance(MINUTE_MS);
      await until(
        () => abortedAtMs !== undefined,
        'the renewal deadline to abort the job',
        FAULT_WAIT_MS,
      );
      await run;
    } finally {
      clockBroken = false;
    }

    // A throw inside the beat timer would otherwise be an uncaught exception that kills the worker.
    const abortedAt = required(abortedAtMs, 'the abort time');
    expect(abortedAt).toBeGreaterThanOrEqual(FAULT_RENEW_DEADLINE_MS - TIMER_JITTER_MS);
    expect(abortedAt).toBeLessThan(FAULT_LEASE_MS);
    const failed = messages(linesFor(id, PINO_WARN), HEARTBEAT_FAILED_MSG);
    expect(failed.length).toBeGreaterThanOrEqual(2);
    for (const line of failed) expect(line).toMatchObject({ err_name: 'ClockOutageError' });
    expect(messages(linesFor(id, PINO_ERROR), RENEWAL_DEADLINE_MSG)).toHaveLength(1);
    expect(required(signal, 'the job signal').reason).toMatchObject({
      message: DEADLINE_ABORT_REASON,
    });
    expect((await jobRow(id)).lease_until).toEqual(at(T0, FAULT_LEASE_MS));
  });

  it('a heartbeat blocked by a row lock is cancelled by the database within the per-beat bound', async () => {
    const id = await enqueueJob('process_inbox');
    const locked = lockedHeartbeatSampler();
    let signal: AbortSignal | undefined;
    let abortedAtMs: number | undefined;
    const sw = startStopwatch();
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          signal = ctx.signal;
          await aborted(ctx.signal);
          abortedAtMs = sw.elapsedMs();
        },
      },
      faultTimings,
    );
    const locker = await tdb.pool.connect();
    let waitingAfterAbort: number | undefined;
    try {
      const run = track(runner.runOnce());
      await until(() => signal !== undefined, 'the handler to start');
      // Taken after the claim committed, so only the heartbeats queue behind it.
      await locker.query('BEGIN');
      await locker.query('SELECT id FROM jobs WHERE id = $1 FOR UPDATE', [id]);
      await until(
        async () => (await locked.sample()) > 0,
        'a heartbeat to wait on the row lock',
        FAULT_WAIT_MS,
      );
      await until(
        async () => {
          await locked.sample();
          return abortedAtMs !== undefined;
        },
        'the renewal deadline to abort the job',
        FAULT_WAIT_MS,
      );
      // A beat sent just before the abort is cancelled within one bound of it; the lock is still held.
      await until(
        async () => (await locked.sample()) === 0,
        'blocked heartbeats to be cancelled while the lock is held',
        FAULT_BEAT_BOUND_MS + DB_CANCEL_MARGIN_MS,
      );
      waitingAfterAbort = await locked.sample();
      await run;
    } finally {
      try {
        await locker.query('ROLLBACK');
      } finally {
        locker.release();
      }
    }

    expect(waitingAfterAbort).toBe(0);
    expect(locked.longestWaitMs()).toBeLessThan(FAULT_BEAT_BOUND_MS + DB_CANCEL_MARGIN_MS);
    expect(required(signal, 'the job signal').reason).toMatchObject({
      message: DEADLINE_ABORT_REASON,
    });
    const failed = messages(linesFor(id, PINO_WARN), HEARTBEAT_FAILED_MSG);
    expect(failed.length).toBeGreaterThanOrEqual(1);
    for (const line of failed) expect(line).toMatchObject({ err_name: PG_ERROR_NAME });
  });
});

describe(`${ADR_0001_WALL_CAP}`, () => {
  it('a handler that ignores its signal is aborted at wallCapMs, stops heartbeating and is reclaimed once the lease expires', async () => {
    const wallCapMs = 500;
    const id = await enqueueJob('process_inbox');
    const hold = gate();
    let signal: AbortSignal | undefined;
    let abortedAfterMs: number | undefined;
    let wallTimerStarted: ReturnType<typeof startStopwatch> | undefined;
    const capped = runnerWith(
      {
        process_inbox: async (ctx) => {
          signal = ctx.signal;
          ctx.signal.addEventListener('abort', () => {
            abortedAfterMs = required(wallTimerStarted, 'the wall timer start').elapsedMs();
          });
          await hold.opened;
        },
      },
      { wallCapMs, heartbeatMs: FAST_HEARTBEAT_MS },
    );
    const realSetTimeout = globalThis.setTimeout;
    const timerSpy = vi
      .spyOn(globalThis, 'setTimeout')
      .mockImplementation((callback, ms, ...args) => {
        if (ms === wallCapMs) wallTimerStarted = startStopwatch();
        return realSetTimeout(callback, ms, ...args);
      });
    try {
      const run = track(capped.runOnce());
      await until(() => signal?.aborted === true, 'the wall cap to abort the handler');

      expect(required(signal, 'the job signal').reason).toMatchObject({ message: 'wall-time cap' });
      expect(required(abortedAfterMs, 'the abort time')).toBeGreaterThanOrEqual(
        wallCapMs - TIMER_JITTER_MS,
      );
      clock.advance(LEASE_MS + 1);
      // Several heartbeat periods: a heartbeat still running would push lease_until past the clock.
      await delay(FAST_HEARTBEAT_MS * 5);
      const reclaimed: ClaimedJob[] = [];
      const second = runnerWith({
        process_inbox: async (ctx) => {
          reclaimed.push(ctx.job);
          await completeJob(ctx);
        },
      });

      expect(await second.runOnce()).toBe(1);
      expect(reclaimed.map((j) => ({ id: j.id, attempts: j.attempts }))).toEqual([
        { id, attempts: 2 },
      ]);
      expect((await jobRow(id)).status).toBe('done');
      hold.open();
      await run;
    } finally {
      timerSpy.mockRestore();
      hold.open();
    }
  });

  it('the wall-time cap prevents a handler starting after a stalled activation commits', async () => {
    const id = await enqueueJob('process_inbox');
    const blocked = holdActivationCommit();
    let handled = false;
    const runner = runnerWith(
      {
        process_inbox: async () => {
          handled = true;
        },
      },
      { db: blocked.db, wallCapMs: 150 },
    );
    try {
      const run = track(runner.runOnce());
      await blocked.waiting;
      await until(
        () => messages(linesFor(id, PINO_WARN), 'job hit its wall-time cap').length === 1,
        'the wall-time cap while activation is blocked',
      );
      expect(handled).toBe(false);
      blocked.resume();
      expect(await run).toBe(0);
      expect(handled).toBe(false);
      expect(await jobRow(id)).toMatchObject({ status: 'running', attempt_started: true });
    } finally {
      blocked.resume();
      await drainThenDestroy(runner, blocked.db);
    }
  });
});

describe(`${ADR_0004_CONCURRENCY}`, () => {
  it.each(['runOnce', 'poll'] as const)(
    'reserves capacity while a %s claim is pending',
    async (mode) => {
      await enqueueJob('process_inbox');
      await enqueueJob('process_inbox');
      const blocked = holdFirstClaimCommit();
      const started: string[] = [];
      const runner = runnerWith(
        {
          process_inbox: async (ctx) => {
            started.push(ctx.job.id);
          },
        },
        {
          db: blocked.db,
          concurrency: 1,
        },
      );
      try {
        const first = mode === 'runOnce' ? track(runner.runOnce()) : undefined;
        if (mode === 'poll') runner.start();
        await blocked.waiting;
        expect(await runner.runOnce()).toBe(0);
        expect(started).toHaveLength(0);
        blocked.resume();
        if (first !== undefined) await first;
        else await until(() => started.length > 0, 'the held claim to dispatch');
        expect(started.length).toBeGreaterThan(0);
      } finally {
        blocked.resume();
        await drainThenDestroy(runner, blocked.db);
      }
    },
  );
  it('with concurrency 2, never more than 2 handlers run at once and every queued job runs', async () => {
    const ids: string[] = [];
    for (let i = 0; i < 6; i++) ids.push(await enqueueJob('process_inbox'));
    let running = 0;
    let peak = 0;
    const done = new Set<string>();
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          running += 1;
          peak = Math.max(peak, running);
          try {
            await delay(40);
            await completeJob(ctx);
            done.add(ctx.job.id);
          } finally {
            running -= 1;
          }
        },
      },
      { concurrency: 2 },
    );

    runner.start();
    await until(() => done.size === ids.length, 'all six jobs to run');

    expect(peak).toBe(2);
    expect([...done].toSorted()).toEqual(ids.toSorted());
  });

  it('with concurrency 2 and both handlers held, the other jobs stay queued and unclaimed', async () => {
    const ids: string[] = [];
    for (let i = 0; i < 4; i++) ids.push(await enqueueJob('process_inbox'));
    const hold = gate();
    const started: string[] = [];
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          started.push(ctx.job.id);
          await hold.opened;
          await completeJob(ctx);
        },
      },
      { concurrency: 2 },
    );

    runner.start();
    await until(() => started.length === 2, 'two handlers to start');
    // Several poll periods: a loop that claims beyond its free slots would lease more jobs here.
    await delay(POLL_MAX_MS * 4);

    expect(started).toHaveLength(2);
    for (const id of ids.filter((i) => !started.includes(i))) {
      expect(await jobRow(id)).toMatchObject({
        status: 'queued',
        attempts: 0,
        lease_token: null,
        lease_until: null,
      });
    }
    hold.open();
    await until(
      async () => (await Promise.all(ids.map(jobRow))).every((r) => r.status === 'done'),
      'all four jobs to run once slots free up',
    );
  });

  it('runOnce runs one claimed batch to completion and returns how many jobs ran', async () => {
    const ids = [
      await enqueueJob('process_inbox'),
      await enqueueJob('wait_timeout'),
      await enqueueJob('retention_sweep'),
    ];
    const runner = runnerWith({
      process_inbox: completing,
      wait_timeout: completing,
      retention_sweep: completing,
    });

    expect(await runner.runOnce()).toBe(3);
    for (const id of ids) expect((await jobRow(id)).status).toBe('done');
    expect(await runner.runOnce()).toBe(0);
  });

  const INVALID_DEPS: Array<{ what: string; patch: Partial<Omit<RunnerDeps, 'handlers'>> }> = [
    { what: 'concurrency 0', patch: { concurrency: 0 } },
    { what: 'leaseMs 0', patch: { leaseMs: 0 } },
    { what: 'heartbeatMs 0', patch: { heartbeatMs: 0 } },
    { what: 'wallCapMs 0', patch: { wallCapMs: 0 } },
    { what: 'a NaN wallCapMs', patch: { wallCapMs: Number.NaN } },
    { what: 'pollMaxMs below pollMinMs', patch: { pollMinMs: 100, pollMaxMs: 50 } },
    { what: 'heartbeatMs equal to leaseMs', patch: { leaseMs: 1_000, heartbeatMs: 1_000 } },
    // leaseMs must exceed 2.5 x heartbeatMs: two beats plus a half-beat retry bound.
    {
      what: 'a lease with no room for a heartbeat and a retry before the renewal deadline',
      patch: { leaseMs: 1_000, heartbeatMs: 400 },
    },
  ];

  it.each(INVALID_DEPS)('createRunner rejects $what with a RangeError', ({ patch }) => {
    expect(() => runnerWith({ process_inbox: completing }, patch)).toThrow(RangeError);
  });

  it('createRunner accepts a lease just above two heartbeats plus a retry', () => {
    expect(() =>
      runnerWith({ process_inbox: completing }, { leaseMs: 1_001, heartbeatMs: 400 }),
    ).not.toThrow();
  });
});

describe(`${ADR_0001_POLL}`, () => {
  it('a claim that returns work is followed by another claim at once; an empty one waits pollMinMs', async () => {
    const pollMinMs = 1_000;
    await enqueueJob('process_inbox');
    const { db, claimTimesMs } = claimRecordingDb();
    // The handler holds until the claims are recorded, so no completion can wake the loop early.
    const hold = gate();
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          await hold.opened;
          await completeJob(ctx);
        },
      },
      { db, pollMinMs, pollMaxMs: 4 * pollMinMs },
    );
    try {
      runner.start();
      await until(() => claimTimesMs.length >= 3, 'three claims');
    } finally {
      hold.open();
      await drainThenDestroy(runner, db);
    }

    // Claim 1 takes the one job, claim 2 follows at once and finds nothing, claim 3 waits.
    // A loop that also slept after work would wait at least pollMinMs; 3/4 of it leaves headroom.
    const [afterWork, afterEmpty] = gaps(claimTimesMs);
    expect(required(afterWork, 'the gap after the claim with work')).toBeLessThan(pollMinMs * 0.75);
    expect(required(afterEmpty, 'the gap after the empty claim')).toBeGreaterThanOrEqual(
      pollMinMs - 5,
    );
  });

  it('idle, the claim interval doubles from pollMinMs and levels off at pollMaxMs', async () => {
    const pollMinMs = 25;
    const pollMaxMs = 400;
    const { db, claimTimesMs } = claimRecordingDb();
    const runner = runnerWith({ process_inbox: completing }, { db, pollMinMs, pollMaxMs });
    try {
      runner.start();
      // 25 + 50 + 100 + 200 + 400 * 4 ms of polling: four intervals at the cap.
      await until(() => claimTimesMs.length >= 9, 'nine idle claims');
    } finally {
      await drainThenDestroy(runner, db);
    }

    // Timers never fire early, so each interval is at least its step of the doubling schedule.
    const intervals = gaps(claimTimesMs).slice(0, 8);
    intervals.forEach((g, i) => {
      const step = Math.min(pollMinMs * 2 ** i, pollMaxMs);
      expect(g, `idle interval ${String(i)}`).toBeGreaterThanOrEqual(step - 5);
      // Loose enough for a slow claim; growth past the cap reaches 4 * pollMaxMs by interval 6.
      expect(g, `idle interval ${String(i)}`).toBeLessThan(3 * pollMaxMs);
    });
    // The median of the four capped intervals ignores one latency spike; doubling past the cap
    // puts it at 2 * pollMaxMs or more.
    const capped = intervals.slice(4).toSorted((a, b) => a - b);
    const median =
      (required(capped[1], 'capped interval 1') + required(capped[2], 'capped interval 2')) / 2;
    expect(median).toBeLessThan(1.5 * pollMaxMs);
    // Starting at the cap instead of pollMinMs would make the first interval about pollMaxMs.
    expect(required(intervals[0], 'the first idle interval')).toBeLessThan(pollMaxMs * 0.75);
  });

  it('after work arrives, the idle backoff starts again from pollMinMs instead of staying at pollMaxMs', async () => {
    const pollMinMs = 25;
    const pollMaxMs = 800;
    const { db, claimTimesMs, elapsedMs } = claimRecordingDb();
    let ran = 0;
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          ran += 1;
          await completeJob(ctx);
        },
      },
      { db, pollMinMs, pollMaxMs },
    );
    let enqueuedAtMs = Number.POSITIVE_INFINITY;
    const firstClaimAfterEnqueue = (): number => claimTimesMs.findIndex((t) => t > enqueuedAtMs);
    try {
      runner.start();
      // 25 + 50 + 100 + 200 + 400 ms: the loop now sleeps pollMaxMs between empty claims.
      await until(() => claimTimesMs.length >= 6, 'the idle backoff to reach the cap');
      await enqueueJob('process_inbox');
      enqueuedAtMs = elapsedMs();
      await until(() => ran === 1, 'the job to run');
      await until(() => {
        const k = firstClaimAfterEnqueue();
        return k >= 0 && claimTimesMs.length >= k + 3;
      }, 'two claims after the one that took the job');
    } finally {
      await drainThenDestroy(runner, db);
    }

    // The first claim sent after the enqueue commits takes the job; the next one finds nothing.
    const k = firstClaimAfterEnqueue();
    // A loop stuck at the cap waits at least pollMaxMs for either gap; 3/4 of it leaves headroom.
    const [afterWork, afterEmpty] = gaps(claimTimesMs.slice(k, k + 3));
    expect(required(afterWork, 'the gap after the claim with work')).toBeLessThan(pollMaxMs * 0.75);
    const idleAgain = required(afterEmpty, 'the gap after the next empty claim');
    expect(idleAgain).toBeGreaterThanOrEqual(pollMinMs - 5);
    expect(idleAgain).toBeLessThan(pollMaxMs * 0.75);
  });

  it('a rejected claim is logged at error with the error name, backs off and keeps polling; a valid job runs once claims work again', async () => {
    const id = await enqueueJob('process_inbox');
    const ran: string[] = [];
    const { db, failClaims } = claimRecordingDb();
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          ran.push(ctx.job.id);
          await completeJob(ctx);
        },
      },
      { db, pollMinMs: 20, pollMaxMs: 100 },
    );
    let rejectedClaims: Line[];
    try {
      failClaims(new ClaimOutageError());
      runner.start();
      await delay(600);
      rejectedClaims = logs.lines().filter((l) => l['level'] === PINO_ERROR);
      failClaims(null);
      await until(() => ran.includes(id), 'the valid job to run once claims work again');
      await until(async () => (await jobRow(id)).status === 'done', 'the job to complete');
    } finally {
      await drainThenDestroy(runner, db);
    }

    // Kept polling but backed off: a hot loop, or one stuck at pollMinMs, logs far more in 600 ms.
    expect(rejectedClaims.length).toBeGreaterThanOrEqual(2);
    expect(rejectedClaims.length).toBeLessThanOrEqual(15);
    for (const line of rejectedClaims) {
      expect(line).toMatchObject({ level: PINO_ERROR, err_name: 'ClaimOutageError' });
    }
  });
});

describe(`${ADR_0001_CLAIM_SECONDS}`, () => {
  it('each claim adds one jobs_claim_seconds observation, measured in seconds', async () => {
    await enqueueJob('process_inbox');
    const before = await claimObservations();
    const { db, claimTimesMs } = claimRecordingDb();
    const sw = startStopwatch();
    const runner = runnerWith({ process_inbox: completing }, { db });
    try {
      runner.start();
      await until(() => claimTimesMs.length >= 5, 'five claims');
    } finally {
      await drainThenDestroy(runner, db);
    }
    const elapsedSeconds = sw.elapsedMs() / 1_000;
    const after = await claimObservations();

    // Holds because drain waits for a claim already in flight before it resolves.
    expect(after.count - before.count).toBe(claimTimesMs.length);
    // Claims ran inside the window, so their summed seconds cannot exceed it; milliseconds would.
    expect(after.sum - before.sum).toBeGreaterThan(0);
    expect(after.sum - before.sum).toBeLessThanOrEqual(elapsedSeconds);
  });
});

describe(`${DESIGN_DRAIN}`, () => {
  it('does not invoke a handler when activation commits after drain', async () => {
    const id = await enqueueJob('process_inbox');
    const blocked = holdActivationCommit();
    let calls = 0;
    const runner = runnerWith(
      {
        process_inbox: async () => {
          calls += 1;
        },
      },
      { db: blocked.db },
    );
    try {
      const run = track(runner.runOnce());
      await blocked.waiting;
      await runner.drain(200, 100);
      blocked.resume();
      expect(await run).toBe(0);
      expect(calls).toBe(0);
      expect(await jobRow(id)).toMatchObject({
        status: 'running',
        attempts: 1,
        attempt_started: true,
      });
    } finally {
      blocked.resume();
      await drainThenDestroy(runner, blocked.db);
    }
  });
  it.each([
    { mode: 'runOnce', afterDeadline: false },
    { mode: 'runOnce', afterDeadline: true },
    { mode: 'poll', afterDeadline: false },
    { mode: 'poll', afterDeadline: true },
  ] as const)(
    'never starts a late $mode claim after drain begins (deadline=$afterDeadline)',
    async ({ mode, afterDeadline }) => {
      const id = await enqueueJob('process_inbox');
      const blocked = holdFirstClaimCommit();
      let started = false;
      const runner = runnerWith(
        {
          process_inbox: async () => {
            started = true;
          },
        },
        { db: blocked.db },
      );
      try {
        const run = mode === 'runOnce' ? track(runner.runOnce()) : undefined;
        if (mode === 'poll') runner.start();
        await blocked.waiting;
        const draining = track(runner.drain(200, 100));
        if (afterDeadline) await draining;
        else await delay(150);
        blocked.resume();
        await blocked.committed;
        if (run !== undefined) await run;
        await draining;
        if (mode === 'poll' && afterDeadline) await runner.drain(5_000, 1_000);
        expect(started).toBe(false);
        expect((await jobRow(id)).status).toBe('running');
      } finally {
        blocked.resume();
        await drainThenDestroy(runner, blocked.db);
      }
    },
  );
  it('drain stops claiming and waits for a running handler that finishes before the abort margin', async () => {
    const id = await enqueueJob('process_inbox');
    const hold = gate();
    let started = false;
    let abortedAtEnd: boolean | undefined;
    const { db, claimTimesMs, elapsedMs } = claimRecordingDb();
    let drainCalledAtMs: number;
    let drainMs: number;
    const runner = runnerWith(
      {
        process_inbox: async (ctx) => {
          started = true;
          await hold.opened;
          await completeJob(ctx);
          // Read before returning: the runner may abort the controller afterwards as cleanup.
          abortedAtEnd = ctx.signal.aborted;
        },
      },
      { db },
    );
    try {
      runner.start();
      await until(() => started, 'the handler to start');

      drainCalledAtMs = elapsedMs();
      const draining = track(runner.drain(3_000, 1_000));
      // Several idle poll periods while the handler holds: a loop still polling would claim here.
      await delay(300);
      hold.open();
      await draining;
      drainMs = elapsedMs() - drainCalledAtMs;
    } finally {
      // Reached early only when a wait failed; on success the second drain is a no-op.
      hold.open();
      await drainThenDestroy(runner, db);
    }

    // A claim already sent when drain was called may still land just after it.
    expect(claimTimesMs.filter((t) => t > drainCalledAtMs + 50)).toEqual([]);
    expect(drainMs).toBeLessThan(2_000);
    expect(abortedAtEnd).toBe(false);
    expect((await jobRow(id)).status).toBe('done');
  });

  it('drain aborts a cooperating handler at timeoutMs - abortMarginMs, which records its outcome before drain resolves', async () => {
    const timeoutMs = 800;
    const marginMs = 300;
    const id = await enqueueJob('process_inbox');
    let started = false;
    let abortedAtMs: number | undefined;
    const sw = startStopwatch();
    const runner = runnerWith({
      process_inbox: async (ctx) => {
        started = true;
        await aborted(ctx.signal);
        abortedAtMs = sw.elapsedMs();
        // Stands for recording the attempt `unknown` instead of leaving it in flight.
        await completeWithMarker(ctx, 'recorded-on-abort');
      },
    });
    runner.start();
    await until(() => started, 'the handler to start');

    const drainCalledAtMs = sw.elapsedMs();
    await runner.drain(timeoutMs, marginMs);
    const drainMs = sw.elapsedMs() - drainCalledAtMs;

    const abortAt = required(abortedAtMs, 'the abort time') - drainCalledAtMs;
    expect(abortAt).toBeGreaterThanOrEqual(timeoutMs - marginMs - 5);
    expect(abortAt).toBeLessThan(timeoutMs);
    // The handler returns right after the abort, so drain need not run to its timeout.
    expect(drainMs).toBeLessThan(timeoutMs);
    expect(await markers()).toEqual(['recorded-on-abort']);
    expect((await jobRow(id)).status).toBe('done');
  });

  it('drain resolves by timeoutMs even when the handler ignores its abort', async () => {
    const timeoutMs = 600;
    const id = await enqueueJob('process_inbox');
    const hold = gate();
    let signal: AbortSignal | undefined;
    const runner = runnerWith({
      process_inbox: async (ctx) => {
        signal = ctx.signal;
        await hold.opened;
      },
    });
    runner.start();
    await until(() => signal !== undefined, 'the handler to start');

    const sw = startStopwatch();
    await runner.drain(timeoutMs, 200);
    const drainMs = sw.elapsedMs();

    expect(drainMs).toBeGreaterThanOrEqual(timeoutMs - 5);
    // Loose on purpose: it only rules out a drain that waits on past its timeout.
    expect(drainMs).toBeLessThan(2 * timeoutMs);
    expect(required(signal, 'the job signal').aborted).toBe(true);
    // Unfinished work is left to lease expiry.
    expect((await jobRow(id)).status).toBe('running');
  });
});

describe(`${ADR_0001_FAIL}`, () => {
  it('a throwing handler is failed with "<name>: <message>" cut to 500 characters; the log names the error but never its message or the payload', async () => {
    const messageSentinel = 'm-sentinel-41d2';
    const message = `${messageSentinel} ${'x'.repeat(600)}`;
    const id = await enqueueJob('process_inbox', { body: { inboxEventId: PAYLOAD_SENTINEL } });
    const runner = runnerWith({ process_inbox: () => Promise.reject(new TypeError(message)) });

    expect(await runner.runOnce()).toBe(1);

    const row = await jobRow(id);
    expect(row).toMatchObject({
      status: 'queued',
      attempts: 1,
      last_error: `TypeError: ${message}`.slice(0, 500),
      lease_token: null,
      lease_until: null,
    });
    expect(row.last_error).toHaveLength(500);
    const throwLine = linesFor(id, PINO_ERROR).find((l) =>
      JSON.stringify(l).includes('"TypeError"'),
    );
    expect(required(throwLine, 'an error line naming TypeError')).toMatchObject({
      job_id: id,
      job_kind: 'process_inbox',
    });
    expect(logs.raw()).not.toContain(messageSentinel);
    expect(logs.raw()).not.toContain(PAYLOAD_SENTINEL);
  });

  it('a handler that throws a non-Error value is failed with a string message cut to 500 characters, never logged', async () => {
    const valueSentinel = 'v-sentinel-8c3e';
    const thrown = `${valueSentinel} ${'y'.repeat(600)}`;
    const id = await enqueueJob('process_inbox');
    // Untyped code or a library may reject with a bare string.
    const runner = runnerWith({ process_inbox: () => Promise.reject(thrown) });

    expect(await runner.runOnce()).toBe(1);

    const row = await jobRow(id);
    expect(row).toMatchObject({ status: 'queued', attempts: 1, lease_token: null });
    expect(typeof row.last_error).toBe('string');
    expect(row.last_error).toHaveLength(500);
    expect(linesFor(id, PINO_ERROR).length).toBeGreaterThanOrEqual(1);
    expect(logs.raw()).not.toContain(valueSentinel);
  });

  // runOnce counts the failed job as run; the loop proves itself by running a later job instead.
  it.each([
    { mode: 'runOnce', ranInBatch: 1 },
    { mode: 'start', ranInBatch: undefined },
  ] as const)(
    'a handler that rejects with a null-prototype object is failed with a string message and the runner keeps going ($mode)',
    async ({ mode, ranInBatch: expectedRanInBatch }) => {
      const id = await enqueueJob('process_inbox');
      // String() throws on it: no toString and no Symbol.toPrimitive.
      const unprintable: unknown = Object.create(null);
      const runner = runnerWith({
        process_inbox: () => Promise.reject(unprintable),
        wait_timeout: completing,
      });

      let ranInBatch: number | undefined;
      if (mode === 'runOnce') {
        ranInBatch = await runner.runOnce();
      } else {
        runner.start();
        await until(async () => (await jobRow(id)).last_error !== null, 'the job to be failed');
        const laterId = await enqueueJob('wait_timeout');
        await until(async () => (await jobRow(laterId)).status === 'done', 'a later job to run');
      }

      expect(ranInBatch).toBe(expectedRanInBatch);
      const row = await jobRow(id);
      expect(row).toMatchObject({
        status: 'queued',
        attempts: 1,
        lease_token: null,
        lease_until: null,
      });
      expect(row.last_error).toBe('object: [unprintable]');
      expect(messages(linesFor(id, PINO_ERROR), HANDLER_THREW_MSG)).toEqual([
        expect.objectContaining({ job_kind: 'process_inbox', err_name: 'object' }),
      ]);
    },
  );

  it.each([
    { field: 'message', errName: 'UnreadableFieldError' },
    { field: 'name', errName: UNKNOWN_ERROR_NAME },
  ] as const)(
    'a handler that rejects with an Error whose $field cannot be read is failed with a string message',
    async ({ field, errName }) => {
      const id = await enqueueJob('process_inbox');
      const runner = runnerWith({ process_inbox: () => Promise.reject(unreadableError(field)) });

      expect(await runner.runOnce()).toBe(1);

      expect(await jobRow(id)).toMatchObject({
        status: 'queued',
        attempts: 1,
        last_error: UNPRINTABLE_FAILURE,
        lease_token: null,
        lease_until: null,
      });
      expect(messages(linesFor(id, PINO_ERROR), HANDLER_THREW_MSG)).toEqual([
        expect.objectContaining({ job_kind: 'process_inbox', err_name: errName }),
      ]);
    },
  );

  it('a dispatch that rejects outside every handler is logged at error with its error name and the poll loop keeps claiming', async () => {
    // A logger that throws stands for a bug outside the handler's try; the loop must survive it.
    logs = capture({
      hooks: {
        logMethod(args, method, level) {
          if (level === PINO_WARN) throw new LogSinkError();
          Reflect.apply(method, this, args);
        },
      },
    });
    // An unknown payload_v takes the release path, whose warn line now throws.
    const seededId = await seedRaw({
      kind: 'process_inbox',
      payloadV: 7,
      payload: { envelope: { accountId: ACCT_A }, body: { inboxEventId: 'ev-1' } },
    });
    const runner = runnerWith({ process_inbox: completing }, { log: logs.logger });

    runner.start();
    await until(
      () => messages(linesFor(seededId, PINO_ERROR), DISPATCH_REJECTED_MSG).length > 0,
      'the rejected dispatch to be logged',
    );
    const validId = await enqueueJob('process_inbox');
    await until(async () => (await jobRow(validId)).status === 'done', 'a later job to run');

    expect(messages(linesFor(seededId, PINO_ERROR), DISPATCH_REJECTED_MSG)).toEqual([
      expect.objectContaining({
        level: PINO_ERROR,
        job_id: seededId,
        job_kind: 'process_inbox',
        err_name: 'LogSinkError',
      }),
    ]);
    expect((await jobRow(seededId)).status).toBe('running');
  });

  it('fail rejecting for a hookless send kind at max_attempts is logged at error; the job stays running and other jobs keep running', async () => {
    const max = KIND_SPECS.send_retry_prompt.maxAttempts;
    const sendId = await enqueueJob('send_retry_prompt', {
      envelope: { waitId: 'w-1', accountId: ACCT_A },
    });
    await setAttempts(sendId, max - 1);
    const otherId = await enqueueJob('process_inbox');
    const before = await deadCount('send_retry_prompt', 'max_attempts');
    const runner = runnerWith({
      send_retry_prompt: () => Promise.reject(new Error('send failed')),
      process_inbox: completing,
    });

    runner.start();
    await until(async () => (await jobRow(otherId)).status === 'done', 'the other job to run');
    await until(
      () => linesFor(sendId, PINO_ERROR).length >= 2,
      'the throw and the rejected fail to be logged',
    );
    const laterId = await enqueueJob('process_inbox');
    await until(
      async () => (await jobRow(laterId)).status === 'done',
      'a job enqueued afterwards to run',
    );

    expect(await jobRow(sendId)).toMatchObject({
      status: 'running',
      attempts: max,
      last_error: null,
      finished_at: null,
    });
    expect((await jobRow(sendId)).lease_token).not.toBeNull();
    for (const line of linesFor(sendId, PINO_ERROR)) {
      expect(line).toMatchObject({ job_kind: 'send_retry_prompt' });
    }
    expect(deadLines(sendId)).toEqual([]);
    expect(await deadCount('send_retry_prompt', 'max_attempts')).toBe(before);
  });

  it("a lease_lost result from fail is logged at warn and leaves the reclaiming worker's lease alone", async () => {
    const id = await enqueueJob('process_inbox');
    const hold = gate();
    let started = false;
    const runner = runnerWith({
      process_inbox: async () => {
        started = true;
        await hold.opened;
        throw new Error('too late');
      },
    });
    const run = track(runner.runOnce());
    await until(() => started, 'the handler to start');

    const thief = await stealLease(id);
    hold.open();
    await run;

    expect(await jobRow(id)).toMatchObject({
      status: 'running',
      attempts: 1,
      lease_token: thief,
      last_error: null,
    });
    const leaseLostLines = linesFor(id, PINO_WARN).filter(
      (l) => typeof l['msg'] === 'string' && /lease[ _]lost/i.test(l['msg']),
    );
    expect(leaseLostLines).toEqual([expect.objectContaining({ job_kind: 'process_inbox' })]);
    expect(deadLines(id)).toEqual([]);
  });
});

describe(`${ADR_0001_DEAD_LINE}`, () => {
  it('uses each runner’s own hooks for failure and exhausted reclaim on the same database', async () => {
    const seen: string[] = [];
    const firstHooks = createOnDeadRegistry();
    const secondHooks = createOnDeadRegistry();
    registerOnDead(firstHooks, 'process_inbox', async () => {
      seen.push('first');
    });
    registerOnDead(secondHooks, 'process_inbox', async () => {
      seen.push('second');
    });
    const first = runnerWith(
      only('process_inbox', () => Promise.reject(new Error('boom'))),
      { hooks: firstHooks },
    );
    const second = runnerWith({}, { hooks: secondHooks });

    const failed = await enqueueJob('process_inbox');
    await setAttempts(failed, KIND_SPECS.process_inbox.maxAttempts - 1);
    expect(await first.runOnce()).toBe(1);
    const reclaimed = await enqueueJob('process_inbox');
    await tdb.sql
      .updateTable('jobs')
      .set({
        status: 'running',
        attempts: KIND_SPECS.process_inbox.maxAttempts,
        lease_token: randomUUID(),
        lease_until: at(T0, -1),
      })
      .where('id', '=', reclaimed)
      .execute();
    expect(await second.runOnce()).toBe(0);
    expect(seen).toEqual(['first', 'second']);
    expect((await jobRow(failed)).status).toBe('dead');
    expect((await jobRow(reclaimed)).status).toBe('dead');
  });

  const DEAD_CASES: Array<{
    what: string;
    kind: JobKind;
    body: unknown;
    envelope: JobEnvelope;
    runId?: string;
    hooked: boolean;
  }> = [
    {
      what: 'an execute_step job with a run_id',
      kind: 'execute_step',
      body: { runId: 'r-dead-1', cursorSeq: 0 },
      envelope: { runId: 'r-dead-1', accountId: ACCT_A },
      runId: 'r-dead-1',
      hooked: true,
    },
    {
      what: 'a process_inbox job without a run_id',
      kind: 'process_inbox',
      body: { inboxEventId: 'ev-dead' },
      envelope: { accountId: ACCT_A },
      hooked: false,
    },
  ];

  it.each(DEAD_CASES)(
    'when fail moves $what to dead, the runner logs one "job dead" line and jobs_dead_total moves once',
    async ({ kind, body, envelope, runId, hooked }) => {
      const max = KIND_SPECS[kind].maxAttempts;
      const id = await enqueueJob(kind, { body, envelope });
      await setAttempts(id, max - 1);
      const before = await deadCount(kind, 'max_attempts');
      const runner = runnerWith(only(kind, () => Promise.reject(new Error('boom'))));

      expect(await runner.runOnce()).toBe(1);

      const row = await jobRow(id);
      expect(row).toMatchObject({ status: 'dead', attempts: max, last_error: 'Error: boom' });
      expect(await deadCount(kind, 'max_attempts')).toBe(before + 1);
      expectOneDeadLine(id, {
        job_kind: kind,
        dedupe_key: required(row.dedupe_key, 'the dedupe key'),
        reason: 'max_attempts',
        ...(runId === undefined ? {} : { run_id: runId }),
      });
      // Only execute_step has a hook in this file; it ran inside the marking transaction.
      expect(hookCalls.map((c) => ({ id: c.job.id, statusInTx: c.statusInTx }))).toEqual(
        hooked ? [{ id, statusInTx: 'dead' }] : [],
      );
    },
  );

  it('a reclaimed job already at max_attempts goes dead at claim, never reaches its handler and is logged once', async () => {
    const max = KIND_SPECS.process_inbox.maxAttempts;
    const id = await enqueueJob('process_inbox');
    // Stands for a worker that died holding the job on its last attempt; the lease has expired.
    await tdb.sql
      .updateTable('jobs')
      .set({ status: 'running', attempts: max, lease_token: randomUUID(), lease_until: at(T0, -1) })
      .where('id', '=', id)
      .execute();
    const before = await deadCount('process_inbox', 'max_attempts');
    const seen: string[] = [];
    const runner = runnerWith({
      process_inbox: async (ctx) => {
        seen.push(ctx.job.id);
        await completeJob(ctx);
      },
    });

    expect(await runner.runOnce()).toBe(0);

    expect(seen).toEqual([]);
    const row = await jobRow(id);
    expect(row).toMatchObject({ status: 'dead', attempts: max });
    expect(await deadCount('process_inbox', 'max_attempts')).toBe(before + 1);
    expectOneDeadLine(id, {
      job_kind: 'process_inbox',
      dedupe_key: required(row.dedupe_key, 'the dedupe key'),
      reason: 'max_attempts',
    });
  });

  it('a malformed-envelope row goes dead with malformed_payload at claim, logged once, and a valid job in the same poll still runs', async () => {
    const malformedId = await seedRaw({
      kind: 'process_inbox',
      payloadV: 1,
      payload: { body: { inboxEventId: PAYLOAD_SENTINEL } },
    });
    const validId = await enqueueJob('process_inbox');
    const before = await deadCount('process_inbox', 'malformed_payload');
    const ran: string[] = [];
    const runner = runnerWith({
      process_inbox: async (ctx) => {
        ran.push(ctx.job.id);
        await completeJob(ctx);
      },
    });

    expect(await runner.runOnce()).toBe(1);

    expect(ran).toEqual([validId]);
    expect((await jobRow(validId)).status).toBe('done');
    expect(await jobRow(malformedId)).toMatchObject({ status: 'dead', attempts: 0 });
    expect(await deadCount('process_inbox', 'malformed_payload')).toBe(before + 1);
    expectOneDeadLine(malformedId, {
      job_kind: 'process_inbox',
      dedupe_key: `seed:${malformedId}`,
      reason: 'malformed_payload',
    });
    expect(logs.raw()).not.toContain(PAYLOAD_SENTINEL);
  });
});

describe(`${ADR_0001_UNKNOWN}`, () => {
  // A kind with no handler is the runtime twin of an unknown kind; the unknown kind itself is
  // covered below with test-only DDL.
  const RELEASE_CASES: Array<{ what: string; kind: JobKind; payloadV: number; body: unknown }> = [
    {
      what: 'a payload_v with no schema',
      kind: 'process_inbox',
      payloadV: 7,
      body: { inboxEventId: 'ev-1' },
    },
    {
      what: 'a body that fails its schema',
      kind: 'process_inbox',
      payloadV: 1,
      body: { inboxEventId: 'ev-1', extra: PAYLOAD_SENTINEL },
    },
    { what: 'a kind with no handler', kind: 'wait_timeout', payloadV: 1, body: { waitId: 'w-1' } },
  ];

  it.each(RELEASE_CASES)(
    '$what is released with +5 min, logged at warn, not dead, and never reaches a handler',
    async ({ kind, payloadV, body }) => {
      const id = await seedRaw({
        kind,
        payloadV,
        payload: { envelope: { accountId: ACCT_A }, body },
      });
      const deadBefore = await deadCount(kind, UNKNOWN_PAYLOAD_V);
      const seen: string[] = [];
      const runner = runnerWith({
        process_inbox: async (ctx) => {
          seen.push(ctx.job.id);
          await completeJob(ctx);
        },
      });

      // A released job never reaches a handler, so it does not count as run.
      expect(await runner.runOnce()).toBe(0);

      expect(seen).toEqual([]);
      expect(await jobRow(id)).toMatchObject({
        status: 'queued',
        attempts: 0,
        run_at: at(T0, RELEASE_DELAY_MS),
        first_released_at: T0,
        lease_token: null,
        lease_until: null,
      });
      expect(linesFor(id, PINO_WARN).length).toBeGreaterThanOrEqual(1);
      expect(deadLines(id)).toEqual([]);
      expect(await deadCount(kind, UNKNOWN_PAYLOAD_V)).toBe(deadBefore);
      expect(logs.raw()).not.toContain(PAYLOAD_SENTINEL);
    },
  );

  // Read from the catalog, so the migration stays the single source of the kind list.
  async function kindCheckDef(): Promise<string> {
    const { rows } = await sql<{
      def: string;
    }>`SELECT pg_get_constraintdef(oid) AS def FROM pg_constraint WHERE conname = 'jobs_kind_check' AND conrelid = 'jobs'::regclass`.execute(
      tdb.sql,
    );
    return required(rows[0], 'the jobs_kind_check definition').def;
  }

  it('an unknown kind is released with +5 min, logged at warn with reason unknown_kind, not dead, and never reaches a handler', async () => {
    const original = await kindCheckDef();
    const id = await seedRaw({
      kind: 'process_inbox',
      payloadV: 1,
      payload: { envelope: { accountId: ACCT_A }, body: V1_FIXTURES.process_inbox },
    });
    // Test-only DDL: the check stands in for a kind a newer or older release wrote.
    await sql`ALTER TABLE jobs DROP CONSTRAINT jobs_kind_check`.execute(tdb.sql);
    try {
      await sql`UPDATE jobs SET kind = ${UNKNOWN_KIND} WHERE id = ${id}`.execute(tdb.sql);
      const deadBefore = await deadCount(UNKNOWN_KIND, UNKNOWN_PAYLOAD_V);
      const seen: string[] = [];
      const recording: JobHandler = async (ctx) => {
        seen.push(ctx.job.id);
        await completeJob(ctx);
      };
      // Every known kind has a handler, so no_handler cannot be the release reason.
      const handlers: RunnerDeps['handlers'] = {};
      for (const kind of JOB_KINDS) handlers[kind] = recording;
      const runner = runnerWith(handlers);

      expect(await runner.runOnce()).toBe(0);

      expect(seen).toEqual([]);
      expect(await jobRow(id)).toMatchObject({
        kind: UNKNOWN_KIND,
        status: 'queued',
        attempts: 0,
        run_at: at(T0, RELEASE_DELAY_MS),
        first_released_at: T0,
        lease_token: null,
        lease_until: null,
      });
      expect(linesFor(id, PINO_WARN)).toContainEqual(
        expect.objectContaining({ job_kind: UNKNOWN_KIND, reason: 'unknown_kind' }),
      );
      expect(deadLines(id)).toEqual([]);
      expect(await deadCount(UNKNOWN_KIND, UNKNOWN_PAYLOAD_V)).toBe(deadBefore);
    } finally {
      try {
        await tdb.sql
          .deleteFrom('jobs')
          .where('kind', 'not in', [...JOB_KINDS])
          .execute();
      } finally {
        await sql`ALTER TABLE jobs ADD CONSTRAINT jobs_kind_check ${sql.raw(original)}`.execute(
          tdb.sql,
        );
      }
    }

    expect(await kindCheckDef()).toBe(original);
  });

  it('released again more than 24 h after the first release, the job goes dead with unknown_payload_v, logs one dead line and shows in listDead', async () => {
    const id = await seedRaw({
      kind: 'process_inbox',
      payloadV: 7,
      payload: { envelope: { runId: 'r-unknown', accountId: ACCT_A }, body: {} },
    });
    const runner = runnerWith({ process_inbox: completing });
    await runner.runOnce();
    expect((await jobRow(id)).first_released_at).toEqual(T0);
    clock.set(at(T0, DAY_MS + 1));
    const deadAt = clock.now();
    const before = await deadCount('process_inbox', UNKNOWN_PAYLOAD_V);

    await runner.runOnce();

    expect(await jobRow(id)).toMatchObject({
      status: 'dead',
      last_error: UNKNOWN_PAYLOAD_V,
      finished_at: deadAt,
    });
    expect(await deadCount('process_inbox', UNKNOWN_PAYLOAD_V)).toBe(before + 1);
    expectOneDeadLine(id, {
      job_kind: 'process_inbox',
      dedupe_key: `seed:${id}`,
      run_id: 'r-unknown',
      reason: UNKNOWN_PAYLOAD_V,
    });
    const listed = await withTx(tdb.db, (tx) => listDead(tx, ACCT_A, { limit: 10 }));
    expect(listed).toEqual([expect.objectContaining({ id, lastError: UNKNOWN_PAYLOAD_V })]);
  });

  it('a successful handling after a release clears first_released_at', async () => {
    const id = await enqueueJob('wait_timeout');
    const noHandler = runnerWith({ process_inbox: completing });
    await noHandler.runOnce();
    expect((await jobRow(id)).first_released_at).toEqual(T0);
    clock.advance(RELEASE_DELAY_MS);
    const seen: Array<Date | null> = [];
    const handling = runnerWith({
      wait_timeout: async (ctx) => {
        seen.push(ctx.job.firstReleasedAt);
        await completeJob(ctx);
      },
    });

    expect(await handling.runOnce()).toBe(1);

    expect(seen).toEqual([T0]);
    expect(await jobRow(id)).toMatchObject({ status: 'done', first_released_at: null });
  });

  it('previous-release v1 fixtures of every kind parse and reach their handler with the parsed body', async () => {
    const ids: string[] = [];
    for (const kind of JOB_KINDS)
      ids.push(
        await seedRaw({
          kind,
          payloadV: 1,
          payload: { envelope: { accountId: ACCT_A }, body: V1_FIXTURES[kind] },
        }),
      );
    const seen: Array<{ kind: string; payloadV: number; body: unknown }> = [];
    const recording: JobHandler = async (ctx) => {
      seen.push({ kind: ctx.job.kind, payloadV: ctx.job.payloadV, body: ctx.body });
      await completeJob(ctx);
    };
    const handlers: RunnerDeps['handlers'] = {};
    for (const kind of JOB_KINDS) handlers[kind] = recording;
    const runner = runnerWith(handlers);

    // Nine kinds at concurrency 4 take three batches; the bound stops a runner that never drains.
    for (let batch = 0; batch < 10; batch++) {
      if ((await runner.runOnce()) === 0) break;
    }

    const byKind = (a: { kind: string }, b: { kind: string }): number =>
      a.kind.localeCompare(b.kind);
    expect(seen.toSorted(byKind)).toEqual(
      JOB_KINDS.map((kind) => ({ kind, payloadV: 1, body: V1_FIXTURES[kind] })).toSorted(byKind),
    );
    for (const id of ids) expect((await jobRow(id)).status).toBe('done');
  });
});

describe(`${ADR_0006_LOG_CONTEXT}`, () => {
  const CONTEXT_CASES: Array<{
    what: string;
    kind: JobKind;
    envelope: JobEnvelope;
    want: (id: string) => LogFields;
  }> = [
    {
      what: 'run_id and account_id from the envelope',
      kind: 'execute_step',
      envelope: { runId: 'r-1', accountId: ACCT_A },
      want: (id) => ({ job_id: id, job_kind: 'execute_step', run_id: 'r-1', account_id: ACCT_A }),
    },
    {
      what: 'no run_id or account_id when the envelope has none',
      kind: 'retention_sweep',
      envelope: {},
      want: (id) => ({ job_id: id, job_kind: 'retention_sweep' }),
    },
  ];

  it.each(CONTEXT_CASES)(
    'a handler runs with job_id, job_kind and $what in its log context',
    async ({ kind, envelope, want }) => {
      const id = await enqueueJob(kind, { envelope });
      const fields: LogFields[] = [];
      const contexts: JobContext[] = [];
      const abortedAtEnd: boolean[] = [];
      const runner = runnerWith(
        only(kind, async (ctx) => {
          fields.push(currentLogFields());
          contexts.push(ctx);
          await completeJob(ctx);
          // Read before returning: the runner may abort the controller afterwards as cleanup.
          abortedAtEnd.push(ctx.signal.aborted);
        }),
      );

      expect(await runner.runOnce()).toBe(1);

      // Strict, so a field passed as undefined counts as present.
      expect(fields).toStrictEqual([want(id)]);
      const ctx = required(contexts[0], 'the job context');
      expect(ctx.job.id).toBe(id);
      expect(ctx.clock).toBe(clock);
      expect(abortedAtEnd).toStrictEqual([false]);
    },
  );
});
