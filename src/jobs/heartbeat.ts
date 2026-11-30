import { sql } from 'kysely';
import type { Clock } from '#clock/clock';
import { sqlOf, type Tx } from '#db/connection';
import type { JobLease } from './port.ts';

export async function heartbeat(
  tx: Tx,
  lease: JobLease,
  opts: { clock: Clock; leaseMs: number; signal?: AbortSignal },
): Promise<boolean> {
  const { clock, leaseMs } = opts;
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) {
    throw new RangeError(`heartbeat: leaseMs must be a positive integer: ${String(leaseMs)}`);
  }
  const db = sqlOf(tx);
  const row = await db
    .selectFrom('jobs')
    .select('lease_until')
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .where('attempt_started', '=', true)
    .forUpdate()
    .executeTakeFirst();
  if (row === undefined) return false;
  const now = clock.now();
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
    throw new RangeError('heartbeat: clock must return a valid Date');
  }
  if (row.lease_until === null || row.lease_until.getTime() <= now.getTime()) return false;
  if (opts.signal?.aborted === true) return false;
  const until = new Date(now.getTime() + leaseMs);
  await db
    .updateTable('jobs')
    .set({ lease_until: sql<Date>`greatest(${sql.ref('lease_until')}, ${until})` })
    .where('id', '=', lease.id)
    .execute();
  return true;
}
