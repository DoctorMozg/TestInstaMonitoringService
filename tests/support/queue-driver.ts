import pino, { type Logger } from 'pino';
import type { Clock } from '#clock/clock';
import { sqlOf, withTx, type Db } from '#db/connection';
import { activate } from '#jobs/activate';
import { claim } from '#jobs/claim';
import type { OnDeadRegistry } from '#jobs/dead';
import { KIND_SPECS, type JobKind } from '#jobs/kinds';
import type { ClaimedJob } from '#jobs/port';
import { reschedule } from '#jobs/results';
import type { JobHandler } from '#jobs/runner';

export interface ClaimedSummary {
  id: string;
  kind: string;
  outcome: 'done' | 'queued' | 'dead' | 'running';
}

export function createQueueDriver(deps: {
  db: Db;
  clock: Clock;
  handlers: Partial<Record<JobKind, JobHandler>>;
  hooks: OnDeadRegistry;
  log?: Logger;
}): {
  drain(opts?: { maxJobs?: number }): Promise<ClaimedSummary[]>;
  runKind(kind: JobKind): Promise<number>;
} {
  const { db, clock, handlers, hooks } = deps;
  const log = deps.log ?? pino({ enabled: false });
  const leaseMs = 600_000;

  async function next(): Promise<ClaimedJob | undefined> {
    return (await claim(db, { now: clock.now(), limit: 1, leaseMs, log, hooks }))[0];
  }

  async function run(job: ClaimedJob): Promise<ClaimedSummary> {
    if (!Object.hasOwn(KIND_SPECS, job.kind)) throw new Error(`unknown job kind ${job.kind}`);
    const kind = job.kind as JobKind;
    const schema = KIND_SPECS[kind].bodySchemas[job.payloadV];
    const handler = handlers[kind];
    if (schema === undefined || handler === undefined)
      throw new Error(`no handler or schema for ${kind}`);
    const parsed = schema.parse(job.body);
    const controller = new AbortController();
    const activation = await withTx(db, (tx) => activate(tx, job, clock, controller.signal));
    if (activation.status === 'activated') {
      await handler({
        job: { ...job, attempts: activation.attempts },
        body: parsed,
        signal: controller.signal,
        clock,
        log,
      });
    }
    const row = await sqlOf(db)
      .selectFrom('jobs')
      .select('status')
      .where('id', '=', job.id)
      .executeTakeFirstOrThrow();
    if (
      row.status !== 'done' &&
      row.status !== 'queued' &&
      row.status !== 'dead' &&
      row.status !== 'running'
    ) {
      throw new Error(`unknown job status ${row.status}`);
    }
    return { id: job.id, kind: job.kind, outcome: row.status };
  }

  async function drain(opts: { maxJobs?: number } = {}): Promise<ClaimedSummary[]> {
    const max = opts.maxJobs ?? 1000;
    if (!Number.isSafeInteger(max) || max < 1)
      throw new RangeError('maxJobs must be a positive integer');
    const summaries: ClaimedSummary[] = [];
    while (summaries.length < max) {
      const job = await next();
      if (job === undefined) break;
      summaries.push(await run(job));
    }
    return summaries;
  }

  async function runKind(kind: JobKind): Promise<number> {
    const held: ClaimedJob[] = [];
    let count = 0;
    try {
      for (let i = 0; i < 1000; i++) {
        const job = await next();
        if (job === undefined) break;
        if (job.kind === kind) {
          await run(job);
          count++;
        } else held.push(job);
      }
    } finally {
      for (const job of held) await withTx(db, (tx) => reschedule(tx, job, job.runAt));
    }
    return count;
  }
  return { drain, runKind };
}
