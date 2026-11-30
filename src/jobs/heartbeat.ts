import { sqlOf, type Db } from '#db/connection';
import type { JobLease } from './port.ts';

export async function heartbeat(
  db: Db,
  lease: JobLease,
  opts: { now: Date; leaseMs: number },
): Promise<boolean> {
  const { now, leaseMs } = opts;
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
    throw new RangeError(`heartbeat: now must be a valid Date: ${String(now)}`);
  }
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) {
    throw new RangeError(`heartbeat: leaseMs must be a positive integer: ${String(leaseMs)}`);
  }
  const res = await sqlOf(db)
    .updateTable('jobs')
    .set({ lease_until: new Date(now.getTime() + leaseMs) })
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .executeTakeFirst();
  return res.numUpdatedRows > 0n;
}
