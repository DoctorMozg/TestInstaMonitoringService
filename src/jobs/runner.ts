import { setTimeout as sleepFor } from 'node:timers/promises';
import type { Logger } from 'pino';
import { startStopwatch, type Clock } from '#clock/clock';
import { withTx, type Db, type Tx } from '#db/connection';
import { runWithLogContext, type LogFields } from '#shared/log-context';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { claim } from './claim.ts';
import type { DeadReason } from './dead.ts';
import { heartbeat } from './heartbeat.ts';
import { KIND_SPECS, type JobKind } from './kinds.ts';
import type { ClaimedJob, DeadJobInfo, FencedResult, JobLease } from './port.ts';
import { fail, release } from './results.ts';

export type JobContext = {
  job: ClaimedJob;
  // Parsed by the kind's schema for job.payloadV.
  body: unknown;
  signal: AbortSignal;
  clock: Clock;
  log: Logger;
};

export type JobHandler = (ctx: JobContext) => Promise<void>;

export type RunnerDeps = {
  db: Db;
  clock: Clock;
  log: Logger;
  handlers: Partial<Record<JobKind, JobHandler>>;
  concurrency: number;
  leaseMs: number;
  heartbeatMs: number;
  wallCapMs: number;
  pollMinMs: number;
  pollMaxMs: number;
};

type Runner = {
  start(): void;
  drain(timeoutMs: number, abortMarginMs: number): Promise<void>;
  runOnce(): Promise<number>;
};

type SettleOutcome = { result: FencedResult; dead?: DeadJobInfo & { reason: DeadReason } };

type ReleaseReason = 'unknown_kind' | 'no_handler' | 'unknown_payload_v' | 'invalid_body';

type Dispatch =
  { run: true; handler: JobHandler; body: unknown } | { run: false; reason: ReleaseReason };

const LAST_ERROR_MAX = 500;
// setTimeout treats larger delays as 1 ms.
const MAX_TIMER_MS = 2_147_483_647;

function assertTimerMs(name: string, value: number): void {
  if (!Number.isSafeInteger(value) || value < 1 || value > MAX_TIMER_MS) {
    throw new RangeError(
      `createRunner: ${name} must be an integer in [1, ${String(MAX_TIMER_MS)}]: ${String(value)}`,
    );
  }
}

function assertDeps(deps: RunnerDeps): void {
  if (!Number.isSafeInteger(deps.concurrency) || deps.concurrency < 1) {
    throw new RangeError(
      `createRunner: concurrency must be a positive integer: ${String(deps.concurrency)}`,
    );
  }
  for (const name of ['leaseMs', 'heartbeatMs', 'wallCapMs', 'pollMinMs', 'pollMaxMs'] as const) {
    assertTimerMs(name, deps[name]);
  }
  if (deps.pollMaxMs < deps.pollMinMs) {
    throw new RangeError(
      `createRunner: pollMaxMs ${String(deps.pollMaxMs)} is below pollMinMs ${String(deps.pollMinMs)}`,
    );
  }
  // A heartbeat slower than the lease cannot keep the lease alive.
  if (deps.heartbeatMs >= deps.leaseMs) {
    throw new RangeError(
      `createRunner: heartbeatMs ${String(deps.heartbeatMs)} must be below leaseMs ${String(deps.leaseMs)}`,
    );
  }
}

function isJobKind(kind: string): kind is JobKind {
  return Object.hasOwn(KIND_SPECS, kind);
}

function errorName(err: unknown): string {
  return err instanceof Error ? err.name : typeof err;
}

// Stored in jobs.last_error only; it can echo payload or platform text, so it is never logged.
function failureMessage(err: unknown): string {
  const text =
    err instanceof Error ? `${err.name}: ${err.message}` : `${typeof err}: ${String(err)}`;
  return text.slice(0, LAST_ERROR_MAX);
}

function jobLogFields(job: ClaimedJob): { job_id: string; job_kind: string } {
  return { job_id: job.id, job_kind: job.kind };
}

function contextFields(job: ClaimedJob): LogFields {
  const fields: LogFields = { job_id: job.id, job_kind: job.kind };
  if (job.envelope.runId !== undefined) fields.run_id = job.envelope.runId;
  if (job.envelope.accountId !== undefined) fields.account_id = job.envelope.accountId;
  return fields;
}

export function createRunner(deps: RunnerDeps): Runner {
  assertDeps(deps);
  const { db, clock, log, handlers, concurrency, leaseMs, heartbeatMs, wallCapMs } = deps;
  const { pollMinMs, pollMaxMs } = deps;

  const inFlight = new Set<Promise<boolean>>();
  const claimsInFlight = new Set<Promise<unknown>>();
  const aborters = new Set<() => void>();
  const stopping = new AbortController();
  let loop: Promise<void> | undefined;
  let wakeLoop: (() => void) | undefined;

  function notifyLoop(): void {
    const wake = wakeLoop;
    wakeLoop = undefined;
    wake?.();
  }

  // Resolves early when drain stops the runner; any other rejection is a real error.
  async function sleep(ms: number): Promise<void> {
    try {
      await sleepFor(ms, undefined, { signal: stopping.signal });
    } catch (err) {
      if (!stopping.signal.aborted) throw err;
    }
  }

  async function timedClaim(limit: number): Promise<ClaimedJob[]> {
    const sw = startStopwatch();
    const pending = claim(db, { now: clock.now(), limit, leaseMs, log });
    claimsInFlight.add(pending);
    try {
      return await pending;
    } finally {
      claimsInFlight.delete(pending);
      metrics.jobsClaimSeconds.observe(sw.elapsedMs() / 1_000);
    }
  }

  function classify(job: ClaimedJob): Dispatch {
    if (!isJobKind(job.kind)) return { run: false, reason: 'unknown_kind' };
    const handler = handlers[job.kind];
    if (handler === undefined) return { run: false, reason: 'no_handler' };
    const schema = KIND_SPECS[job.kind].bodySchemas[job.payloadV];
    if (schema === undefined) return { run: false, reason: 'unknown_payload_v' };
    const parsed = schema.safeParse(job.body);
    if (!parsed.success) return { run: false, reason: 'invalid_body' };
    return { run: true, handler, body: parsed.data };
  }

  function logDead(dead: DeadJobInfo & { reason: DeadReason }): void {
    log.error(
      {
        job_id: dead.id,
        job_kind: dead.kind,
        dedupe_key: dead.dedupeKey,
        ...(dead.envelope.runId === undefined ? {} : { run_id: dead.envelope.runId }),
        reason: dead.reason,
      },
      'job dead',
    );
  }

  // Runs the settle op in a fresh transaction; its dead counter fires only after the commit.
  async function settleWith(
    job: ClaimedJob,
    op: 'fail' | 'release',
    run: (tx: Tx, lease: JobLease, post: PostCommit) => Promise<SettleOutcome>,
  ): Promise<void> {
    const lease: JobLease = { id: job.id, leaseToken: job.leaseToken };
    const post = new PostCommit();
    let outcome: SettleOutcome;
    try {
      outcome = await withTx(db, (tx) => run(tx, lease, post));
    } catch (err) {
      post.discard();
      // The job stays running and is reclaimed once its lease expires.
      log.error(
        { ...jobLogFields(job), err_name: errorName(err) },
        `${op} rejected; job left running until its lease expires`,
      );
      return;
    }
    // Nothing was written on lease_lost, so committing the empty transaction equals a rollback.
    post.flush();
    if (outcome.dead !== undefined) {
      logDead(outcome.dead);
    } else if (outcome.result === 'lease_lost') {
      log.warn(jobLogFields(job), `${op}: lease lost; another worker holds the job`);
    }
  }

  async function releaseJob(job: ClaimedJob, reason: ReleaseReason): Promise<void> {
    log.warn(
      { ...jobLogFields(job), payload_v: job.payloadV, reason },
      'job cannot be handled by this worker; releasing it',
    );
    await settleWith(job, 'release', (tx, lease, post) =>
      release(tx, lease, { now: clock.now(), post }),
    );
  }

  async function runJob(job: ClaimedJob, handler: JobHandler, body: unknown): Promise<void> {
    const lease: JobLease = { id: job.id, leaseToken: job.leaseToken };
    const controller = new AbortController();
    let beatTimer: NodeJS.Timeout | undefined;
    let beating = true;

    const stopBeats = (): void => {
      beating = false;
      clearTimeout(beatTimer);
    };
    // An aborted job stops heartbeating, so its lease runs out and another worker reclaims it.
    const abort = (reason: string): void => {
      stopBeats();
      if (!controller.signal.aborted) controller.abort(new Error(reason));
    };
    const abortForDrain = (): void => abort('worker draining');
    aborters.add(abortForDrain);

    const beat = async (): Promise<void> => {
      try {
        const held = await heartbeat(db, lease, { now: clock.now(), leaseMs });
        if (!beating) return;
        if (!held) {
          log.warn(jobLogFields(job), 'heartbeat found the job no longer held; aborting it');
          abort('heartbeat lost the lease');
          return;
        }
      } catch (err) {
        if (!beating) return;
        log.warn({ ...jobLogFields(job), err_name: errorName(err) }, 'heartbeat failed');
      }
      scheduleBeat();
    };
    const scheduleBeat = (): void => {
      beatTimer = setTimeout(() => {
        void beat();
      }, heartbeatMs);
    };
    scheduleBeat();
    const wallCapTimer = setTimeout(() => {
      log.warn({ ...jobLogFields(job), wall_cap_ms: wallCapMs }, 'job hit its wall-time cap');
      abort('wall-time cap');
    }, wallCapMs);

    try {
      await runWithLogContext(contextFields(job), async () => {
        try {
          await handler({ job, body, signal: controller.signal, clock, log });
        } catch (err) {
          log.error({ ...jobLogFields(job), err_name: errorName(err) }, 'job handler threw');
          const message = failureMessage(err);
          await settleWith(job, 'fail', (tx, l, post) =>
            fail(tx, l, { message }, { now: clock.now(), post }),
          );
        }
      });
    } finally {
      stopBeats();
      clearTimeout(wallCapTimer);
      aborters.delete(abortForDrain);
    }
  }

  // Resolves true when a handler ran (even if it threw), false when the job was released.
  function dispatch(job: ClaimedJob): Promise<boolean> {
    const d = classify(job);
    const work = d.run
      ? runJob(job, d.handler, d.body).then(() => true)
      : releaseJob(job, d.reason).then(() => false);
    const tracked = work.finally(() => {
      inFlight.delete(tracked);
      notifyLoop();
    });
    inFlight.add(tracked);
    return tracked;
  }

  async function pollLoop(): Promise<void> {
    let idleMs = pollMinMs;
    const backOff = async (): Promise<void> => {
      await sleep(idleMs);
      idleMs = Math.min(idleMs * 2, pollMaxMs);
    };
    while (!stopping.signal.aborted) {
      const free = concurrency - inFlight.size;
      if (free <= 0) {
        await new Promise<void>((resolve) => {
          wakeLoop = resolve;
        });
        continue;
      }
      let jobs: ClaimedJob[];
      try {
        jobs = await timedClaim(free);
      } catch (err) {
        // Pino would serialize the message; the name is enough to tell an outage from a bug.
        log.error({ err_name: errorName(err) }, 'claim failed; backing off');
        await backOff();
        continue;
      }
      if (jobs.length === 0) {
        await backOff();
        continue;
      }
      idleMs = pollMinMs;
      for (const job of jobs) void dispatch(job);
    }
  }

  async function settled(): Promise<void> {
    await loop;
    while (claimsInFlight.size > 0 || inFlight.size > 0) {
      await Promise.allSettled([...claimsInFlight, ...inFlight]);
    }
  }

  return {
    start(): void {
      if (loop !== undefined) throw new Error('createRunner: start() was already called');
      if (stopping.signal.aborted) throw new Error('createRunner: start() after drain()');
      log.info({ concurrency }, 'job runner started');
      loop = pollLoop();
    },

    async drain(timeoutMs: number, abortMarginMs: number): Promise<void> {
      assertTimerMs('drain timeoutMs', timeoutMs);
      if (!Number.isSafeInteger(abortMarginMs) || abortMarginMs < 0 || abortMarginMs > timeoutMs) {
        throw new RangeError(
          `drain: abortMarginMs must be an integer in [0, ${String(timeoutMs)}]: ${String(abortMarginMs)}`,
        );
      }
      stopping.abort();
      notifyLoop();
      let deadlineTimer: NodeJS.Timeout | undefined;
      // Aborting before the deadline gives a mid-send handler time to record its attempt.
      const abortTimer = setTimeout(() => {
        for (const abort of aborters) abort();
      }, timeoutMs - abortMarginMs);
      const deadline = new Promise<'timeout'>((resolve) => {
        deadlineTimer = setTimeout(() => resolve('timeout'), timeoutMs);
      });
      try {
        const outcome = await Promise.race([settled().then(() => 'settled' as const), deadline]);
        if (outcome === 'timeout') {
          log.warn(
            { running: inFlight.size },
            'drain timed out; unfinished jobs are reclaimed after their lease',
          );
        } else {
          log.info('job runner drained');
        }
      } finally {
        clearTimeout(abortTimer);
        clearTimeout(deadlineTimer);
      }
    },

    async runOnce(): Promise<number> {
      if (stopping.signal.aborted) return 0;
      const free = concurrency - inFlight.size;
      if (free <= 0) return 0;
      const jobs = await timedClaim(free);
      const ran = await Promise.all(jobs.map(dispatch));
      return ran.filter(Boolean).length;
    },
  };
}
