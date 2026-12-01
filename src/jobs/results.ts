import { sql } from 'kysely';
import { sqlOf, type Tx } from '#db/connection';
import { metrics } from '#shared/metrics';
import type { PostCommit } from '#shared/post-commit';
import { backoffMs } from './kinds.ts';
import { markDead, type DeadReason, type OnDeadRegistry } from './dead.ts';
import type { DeadJobInfo, FencedResult, JobLease } from './port.ts';

type SettleOutcome = { result: FencedResult; dead?: DeadJobInfo & { reason: DeadReason } };

const RELEASE_DELAY_MS = 5 * 60_000;
const RELEASE_DEAD_AFTER_MS = 24 * 60 * 60_000;
const UNKNOWN_PAYLOAD_V = 'unknown_payload_v';

function assertValidDate(fn: string, name: string, value: Date): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new RangeError(`${fn}: ${name} must be a valid Date: ${String(value)}`);
  }
}

function toLeaseResult(numUpdatedRows: bigint): FencedResult {
  return numUpdatedRows > 0n ? 'ok' : 'lease_lost';
}

// Locks the fenced row, so the read value and the update that follows cannot interleave with a reclaim.
function lockFenced(tx: Tx, lease: JobLease) {
  return sqlOf(tx)
    .selectFrom('jobs')
    .select(['attempts', 'max_attempts', 'first_released_at'])
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .forUpdate()
    .executeTakeFirst();
}

// The counter waits for the caller's commit, so a rolled-back dead mark is never counted.
async function markDeadCounted(
  tx: Tx,
  lease: JobLease,
  p: { reason: DeadReason; lastError: string; now: Date; post: PostCommit; hooks: OnDeadRegistry },
): Promise<SettleOutcome> {
  const outcome = await markDead(tx, lease, {
    reason: p.reason,
    lastError: p.lastError,
    now: p.now,
    hooks: p.hooks,
    post: p.post,
  });
  const dead = outcome.dead;
  if (dead !== undefined) {
    p.post.add(() => metrics.jobsDeadTotal.inc({ kind: dead.kind, reason: dead.reason }));
  }
  return outcome;
}

export async function complete(tx: Tx, lease: JobLease, now: Date): Promise<FencedResult> {
  assertValidDate('complete', 'now', now);
  const res = await sqlOf(tx)
    .updateTable('jobs')
    .set({
      status: 'done',
      attempt_started: false,
      finished_at: now,
      first_released_at: null,
      lease_token: null,
      lease_until: null,
    })
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .executeTakeFirst();
  return toLeaseResult(res.numUpdatedRows);
}

export async function fail(
  tx: Tx,
  lease: JobLease,
  err: { message: string },
  opts: { now: Date; runAt?: Date; post: PostCommit; hooks: OnDeadRegistry },
): Promise<SettleOutcome> {
  const { now, runAt, post, hooks } = opts;
  assertValidDate('fail', 'now', now);
  if (runAt !== undefined) assertValidDate('fail', 'runAt', runAt);
  if (typeof err.message !== 'string') {
    throw new TypeError(`fail: message must be a string: ${String(err.message)}`);
  }

  const row = await lockFenced(tx, lease);
  if (row === undefined) return { result: 'lease_lost' };
  // An explicit runAt never buys an attempt past the budget.
  if (row.attempts >= row.max_attempts) {
    return markDeadCounted(tx, lease, {
      reason: 'max_attempts',
      lastError: err.message,
      now,
      post,
      hooks,
    });
  }

  // Backoff needs a positive attempt even for a malformed or hand-edited row.
  const nextRunAt = runAt ?? new Date(now.getTime() + backoffMs(Math.max(row.attempts, 1)));
  const res = await sqlOf(tx)
    .updateTable('jobs')
    .set({
      status: 'queued',
      attempt_started: false,
      run_at: nextRunAt,
      last_error: err.message,
      lease_token: null,
      lease_until: null,
    })
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .executeTakeFirst();
  return { result: toLeaseResult(res.numUpdatedRows) };
}

export async function reschedule(tx: Tx, lease: JobLease, runAt: Date): Promise<FencedResult> {
  assertValidDate('reschedule', 'runAt', runAt);
  const res = await sqlOf(tx)
    .updateTable('jobs')
    .set((eb) => ({
      status: 'queued',
      attempt_started: false,
      run_at: runAt,
      attempts: sql<number>`CASE WHEN ${eb.ref('attempt_started')} THEN ${eb.ref('attempts')} - 1 ELSE ${eb.ref('attempts')} END`,
      lease_token: null,
      lease_until: null,
    }))
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .executeTakeFirst();
  return toLeaseResult(res.numUpdatedRows);
}

export async function release(
  tx: Tx,
  lease: JobLease,
  opts: { now: Date; post: PostCommit; hooks: OnDeadRegistry },
): Promise<SettleOutcome> {
  const { now, post, hooks } = opts;
  assertValidDate('release', 'now', now);

  const row = await lockFenced(tx, lease);
  if (row === undefined) return { result: 'lease_lost' };
  const firstReleasedAt = row.first_released_at;
  // Strictly older than 24 h: a release at exactly 24 h is still rescheduled.
  if (
    firstReleasedAt !== null &&
    now.getTime() - firstReleasedAt.getTime() > RELEASE_DEAD_AFTER_MS
  ) {
    return markDeadCounted(tx, lease, {
      reason: 'unknown_payload_v',
      lastError: UNKNOWN_PAYLOAD_V,
      now,
      post,
      hooks,
    });
  }

  const res = await sqlOf(tx)
    .updateTable('jobs')
    .set((eb) => ({
      status: 'queued',
      attempt_started: false,
      run_at: new Date(now.getTime() + RELEASE_DELAY_MS),
      attempts: sql<number>`CASE WHEN ${eb.ref('attempt_started')} THEN ${eb.ref('attempts')} - 1 ELSE ${eb.ref('attempts')} END`,
      first_released_at: firstReleasedAt ?? now,
      lease_token: null,
      lease_until: null,
    }))
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .executeTakeFirst();
  return { result: toLeaseResult(res.numUpdatedRows) };
}
