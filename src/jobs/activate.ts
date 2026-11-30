import type { Clock } from '#clock/clock';
import { sqlOf, type Tx } from '#db/connection';
import type { JobLease } from './port.ts';

export type ActivationResult =
  { status: 'activated'; attempts: number } | { status: 'lease_lost' } | { status: 'exhausted' };

// The caller must wait for the transaction to commit before invoking the handler.
export async function activate(
  tx: Tx,
  lease: JobLease,
  clock: Clock,
  signal: AbortSignal,
): Promise<ActivationResult> {
  if (typeof lease.id !== 'string' || lease.id.length === 0) {
    throw new TypeError('activate: job id must be a nonempty string');
  }
  if (typeof lease.leaseToken !== 'string' || lease.leaseToken.length === 0) {
    throw new TypeError('activate: lease token must be a nonempty string');
  }
  const db = sqlOf(tx);
  const row = await db
    .selectFrom('jobs')
    .select(['attempts', 'max_attempts', 'lease_until'])
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .where('attempt_started', '=', false)
    .forUpdate()
    .executeTakeFirst();
  if (row === undefined || signal.aborted) return { status: 'lease_lost' };
  // Reading time only after the lock prevents a blocked activation using stale time.
  const now = clock.now();
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
    throw new RangeError('activate: clock must return a valid Date');
  }
  if (row.lease_until === null || row.lease_until.getTime() <= now.getTime()) {
    return { status: 'lease_lost' };
  }
  if (row.attempts >= row.max_attempts) return { status: 'exhausted' };
  if (signal.aborted) return { status: 'lease_lost' };
  const attempts = row.attempts + 1;
  await db
    .updateTable('jobs')
    .set({ attempt_started: true, attempts })
    .where('id', '=', lease.id)
    .execute();
  return { status: 'activated', attempts };
}
