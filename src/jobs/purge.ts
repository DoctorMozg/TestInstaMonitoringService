import { sqlOf, type Tx } from '#db/connection';

const RETENTION_MS = 7 * 86_400_000;

function assertParams(now: Date, limit: number): void {
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new RangeError(`purge: limit must be a positive integer: ${String(limit)}`);
  }
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
    throw new RangeError(`purge: now must be a valid Date: ${String(now)}`);
  }
}

// Dead rows of other kinds stay for listDead and a human; only subscription_check ones age out
// (ADR-0008 row 13).
export async function purge(tx: Tx, p: { now: Date; limit: number }): Promise<number> {
  assertParams(p.now, p.limit);
  const cutoff = new Date(p.now.getTime() - RETENTION_MS);
  const db = sqlOf(tx);
  // The repeated status IN list lets the planner match jobs_purge_idx's partial predicate.
  const result = await db
    .deleteFrom('jobs')
    .where('id', 'in', (eb) =>
      eb
        .selectFrom('jobs')
        .select('id')
        .where('status', 'in', ['done', 'dead'])
        .where('finished_at', '<', cutoff)
        .where((w) => w.or([w('status', '=', 'done'), w('kind', '=', 'subscription_check')]))
        .orderBy('finished_at')
        .limit(p.limit),
    )
    .executeTakeFirst();
  return Number(result.numDeletedRows);
}
