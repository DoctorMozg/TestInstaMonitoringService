import { setTimeout as sleepFor } from 'node:timers/promises';
import type { Logger } from 'pino';
import { startStopwatch, type Clock, type Stopwatch } from '#clock/clock';
import { withTx, type Db, type Tx } from '#db/connection';
import { runWithLogContext, type LogFields } from '#shared/log-context';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { claim } from './claim.ts';
import { activate } from './activate.ts';
import type { DeadReason, OnDeadRegistry } from './dead.ts';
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
  hooks: OnDeadRegistry;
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

// Half the interval, so one retry of a failed or stalled beat fits before the renewal deadline.
function heartbeatRetryMs(heartbeatMs: number): number {
  return Math.max(1, Math.floor(heartbeatMs / 2));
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
  // The renewal deadline (leaseMs - heartbeatMs) must leave room for a heartbeat and one retry.
  const retryMs = heartbeatRetryMs(deps.heartbeatMs);
  const minLeaseMs = 2 * deps.heartbeatMs + retryMs;
  if (deps.leaseMs <= minLeaseMs) {
    throw new RangeError(
      `createRunner: leaseMs ${String(deps.leaseMs)} must exceed 2 * heartbeatMs ${String(deps.heartbeatMs)} + ${String(retryMs)} (${String(minLeaseMs)}) so a heartbeat and a retry fit before the renewal deadline`,
    );
  }
}

function isJobKind(kind: string): kind is JobKind {
  return Object.hasOwn(KIND_SPECS, kind);
}

// Called from catch blocks, so a throwing or non-string name must not escape them.
function errorName(err: unknown): string {
  try {
    if (!(err instanceof Error)) return typeof err;
    const name: unknown = err.name;
    return typeof name === 'string' ? name : 'unknown';
  } catch {
    return 'unknown';
  }
}

// Null prototypes, throwing toString or name/message getters break the text; the job must still be failed.
function describeFailure(err: unknown): string {
  try {
    return err instanceof Error ? `${err.name}: ${err.message}` : `${typeof err}: ${String(err)}`;
  } catch {
    return `${typeof err}: [unprintable]`;
  }
}

// Stored in jobs.last_error only; it can echo payload or platform text, so it is never logged.
function failureMessage(err: unknown): string {
  return describeFailure(err).slice(0, LAST_ERROR_MAX);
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
  const { pollMinMs, pollMaxMs, hooks } = deps;
  const renewDeadlineMs = leaseMs - heartbeatMs;
  const retryMs = heartbeatRetryMs(heartbeatMs);

  const inFlight = new Set<Promise<boolean>>();
  const claimsInFlight = new Set<Promise<unknown>>();
  const aborters = new Set<() => void>();
  const stopping = new AbortController();
  let loop: Promise<void> | undefined;
  let wakeLoop: (() => void) | undefined;
  let reservedSlots = 0;
  // Keep timed-out transactions bounded even if pool checkout or COMMIT never returns.
  let pendingHeartbeats = 0;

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

  // claimedAt starts before the now that set lease_until, so it is a safe first renewal anchor.
  async function timedClaim(limit: number): Promise<{ jobs: ClaimedJob[]; claimedAt: Stopwatch }> {
    const sw = startStopwatch();
    const pending = claim(db, { now: clock.now(), limit, leaseMs, log, hooks });
    claimsInFlight.add(pending);
    try {
      return { jobs: await pending, claimedAt: sw };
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
      release(tx, lease, { now: clock.now(), post, hooks }),
    );
  }

  async function runJob(
    job: ClaimedJob,
    handler: JobHandler,
    body: unknown,
    claimedAt: Stopwatch,
  ): Promise<boolean> {
    const lease: JobLease = { id: job.id, leaseToken: job.leaseToken };
    const controller = new AbortController();
    const beatController = new AbortController();
    let beatTimer: NodeJS.Timeout | undefined;
    let deadlineTimer: NodeJS.Timeout | undefined;
    let beating = true;
    let latestBeat = 0;
    // Starts before the now that set lease_until, so the time left is never overstated.
    let renewedAt = claimedAt;

    const stopBeats = (): void => {
      beating = false;
      beatController.abort();
      clearTimeout(beatTimer);
      clearTimeout(deadlineTimer);
    };
    // An aborted job stops heartbeating, so its lease runs out and another worker reclaims it.
    const abort = (reason: string): void => {
      stopBeats();
      if (!controller.signal.aborted) controller.abort(new Error(reason));
    };
    const abortForDrain = (): void => abort('worker draining');
    aborters.add(abortForDrain);

    const expire = (): void => {
      log.error(
        { ...jobLogFields(job), renew_deadline_ms: renewDeadlineMs },
        'lease renewal deadline passed; aborting the job',
      );
      abort('lease renewal deadline');
    };
    const armDeadline = (): void => {
      clearTimeout(deadlineTimer);
      // Rounded up: a timer that fires early would abort before the deadline has passed.
      const leftMs = Math.max(0, Math.ceil(renewDeadlineMs - renewedAt.elapsedMs()));
      if (leftMs === 0) expire();
      else deadlineTimer = setTimeout(expire, leftMs);
    };
    const scheduleBeat = (ms: number): void => {
      clearTimeout(beatTimer);
      beatTimer = setTimeout(beat, ms);
    };
    const beat = (): void => {
      if (pendingHeartbeats >= 2 * concurrency) {
        log.warn(jobLogFields(job), 'heartbeat capacity exhausted; retrying');
        scheduleBeat(retryMs);
        return;
      }
      const seq = ++latestBeat;
      const sw = startStopwatch();
      pendingHeartbeats += 1;
      // A synchronous throw (clock, argument checks) becomes a rejection, i.e. a failed beat.
      // The server bounds the UPDATE; the capacity limit also covers checkout and commit stalls.
      const call = (async () =>
        withTx(
          db,
          async (tx) => {
            if (!beating) return false;
            if (renewedAt.elapsedMs() >= renewDeadlineMs) expire();
            if (!beating) return false;
            return heartbeat(tx, lease, { clock, leaseMs, signal: beatController.signal });
          },
          {
            statementTimeoutMs: retryMs,
          },
        ))();
      // Still pending at retryMs, the call counts as failed and the next beat goes out.
      beatTimer = setTimeout(() => {
        log.warn({ ...jobLogFields(job), timeout_ms: retryMs }, 'heartbeat timed out; retrying');
        beat();
      }, retryMs);
      void call.then(
        (held) => {
          pendingHeartbeats -= 1;
          if (!beating) return;
          // Applied even after the bound fired: a definite lease-lost answer must never be dropped.
          if (!held) {
            log.warn(jobLogFields(job), 'heartbeat found the job no longer held; aborting it');
            abort('heartbeat lost the lease');
            return;
          }
          // heartbeat never moves lease_until back, so a later-started success is a safe anchor.
          if (sw.elapsedMs() < renewedAt.elapsedMs()) {
            renewedAt = sw;
            armDeadline();
          }
          // Counted from the beat's start, so a slow success does not eat the retry window.
          if (beating && seq === latestBeat)
            scheduleBeat(Math.max(0, heartbeatMs - sw.elapsedMs()));
        },
        (err: unknown) => {
          pendingHeartbeats -= 1;
          if (!beating) return;
          log.warn({ ...jobLogFields(job), err_name: errorName(err) }, 'heartbeat failed');
          if (seq === latestBeat) scheduleBeat(retryMs);
        },
      );
    };
    armDeadline();
    const wallCapTimer = setTimeout(() => {
      log.warn({ ...jobLogFields(job), wall_cap_ms: wallCapMs }, 'job hit its wall-time cap');
      abort('wall-time cap');
    }, wallCapMs);

    try {
      return await runWithLogContext(contextFields(job), async () => {
        if (beating && renewedAt.elapsedMs() >= renewDeadlineMs) expire();
        if (!beating || stopping.signal.aborted) return false;
        let activation;
        try {
          activation = await withTx(
            db,
            (tx) =>
              activate(tx, lease, clock, AbortSignal.any([controller.signal, stopping.signal])),
            { statementTimeoutMs: retryMs },
          );
        } catch (err) {
          log.error(
            { ...jobLogFields(job), err_name: errorName(err) },
            'activation failed; job left for reclaim',
          );
          return false;
        }
        if (activation.status === 'lease_lost') {
          log.warn(jobLogFields(job), 'activation lost the lease');
          return false;
        }
        if (activation.status === 'exhausted') {
          await settleWith(job, 'fail', (tx, l, post) =>
            fail(tx, l, { message: 'attempt budget exhausted' }, { now: clock.now(), post, hooks }),
          );
          return false;
        }
        if (beating && renewedAt.elapsedMs() >= renewDeadlineMs) expire();
        if (!beating || stopping.signal.aborted) return false;
        scheduleBeat(Math.max(0, heartbeatMs - renewedAt.elapsedMs()));
        const activeJob = { ...job, attempts: activation.attempts };
        try {
          await handler({ job: activeJob, body, signal: controller.signal, clock, log });
        } catch (err) {
          log.error({ ...jobLogFields(job), err_name: errorName(err) }, 'job handler threw');
          const message = failureMessage(err);
          await settleWith(job, 'fail', (tx, l, post) =>
            fail(tx, l, { message }, { now: clock.now(), post, hooks }),
          );
        }
        return true;
      });
    } finally {
      stopBeats();
      clearTimeout(wallCapTimer);
      aborters.delete(abortForDrain);
    }
  }

  // Resolves true only when a handler ran, even if it threw.
  function dispatch(job: ClaimedJob, claimedAt: Stopwatch): Promise<boolean> {
    const d = classify(job);
    const work = d.run
      ? runJob(job, d.handler, d.body, claimedAt)
      : releaseJob(job, d.reason).then(() => false);
    const tracked = work.finally(() => {
      inFlight.delete(tracked);
      notifyLoop();
    });
    inFlight.add(tracked);
    return tracked;
  }

  async function claimAndDispatch(): Promise<Array<{ job: ClaimedJob; work: Promise<boolean> }>> {
    if (stopping.signal.aborted) return [];
    const free = concurrency - inFlight.size - reservedSlots;
    if (free <= 0) return [];
    // Reserve until every returned job is tracked, including the continuation after claim commits.
    reservedSlots += free;
    try {
      const { jobs, claimedAt } = await timedClaim(free);
      if (stopping.signal.aborted) {
        if (jobs.length > 0) {
          log.info({ count: jobs.length }, 'claimed jobs left for lease expiry during drain');
        }
        return [];
      }
      return jobs.map((job) => ({ job, work: dispatch(job, claimedAt) }));
    } finally {
      reservedSlots -= free;
      notifyLoop();
    }
  }

  async function pollLoop(): Promise<void> {
    let idleMs = pollMinMs;
    const backOff = async (): Promise<void> => {
      await sleep(idleMs);
      idleMs = Math.min(idleMs * 2, pollMaxMs);
    };
    while (!stopping.signal.aborted) {
      const free = concurrency - inFlight.size - reservedSlots;
      if (free <= 0) {
        await new Promise<void>((resolve) => {
          wakeLoop = resolve;
        });
        continue;
      }
      let claimed: Array<{ job: ClaimedJob; work: Promise<boolean> }>;
      try {
        claimed = await claimAndDispatch();
      } catch (err) {
        // Pino would serialize the message; the name is enough to tell an outage from a bug.
        log.error({ err_name: errorName(err) }, 'claim failed; backing off');
        await backOff();
        continue;
      }
      if (claimed.length === 0) {
        await backOff();
        continue;
      }
      idleMs = pollMinMs;
      for (const { job, work } of claimed) {
        // Last resort: runJob and releaseJob handle their own errors, so only a bug lands here.
        void work.catch((err: unknown) => {
          log.error(
            { ...jobLogFields(job), err_name: errorName(err) },
            'job dispatch rejected; the job is reclaimed after its lease',
          );
        });
      }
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
      const claimed = await claimAndDispatch();
      const ran = await Promise.all(claimed.map(({ work }) => work));
      return ran.filter(Boolean).length;
    },
  };
}
