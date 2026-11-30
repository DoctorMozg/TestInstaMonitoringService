import { sql, type Expression, type ExpressionBuilder, type SqlBool } from 'kysely';
import { sqlOf, type Tx } from '#db/connection';
import type { DB } from '#db/types';

const RETENTION_MS = 7 * 86_400_000;
// Literals, not bind parameters: only a literal lets a generic plan match jobs_purge_idx's predicate.
const DONE = sql.lit('done');
const DEAD = sql.lit('dead');

function assertParams(now: Date, limit: number): void {
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new RangeError(`purge: limit must be a positive integer: ${String(limit)}`);
  }
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
    throw new RangeError(`purge: now must be a valid Date: ${String(now)}`);
  }
}

// Status IN stays in the AND so the planner can match jobs_purge_idx's partial predicate.
function purgeable(cutoff: Date): (eb: ExpressionBuilder<DB, 'jobs'>) => Expression<SqlBool> {
  return (eb) =>
    eb.and([
      eb('status', 'in', [DONE, DEAD]),
      eb('finished_at', '<', cutoff),
      eb.or([eb('status', '=', DONE), eb('kind', '=', 'subscription_check')]),
    ]);
}

// Dead rows of other kinds stay for listDead and a human; only subscription_check ones age out
// (ADR-0008 row 13).
export async function purge(tx: Tx, p: { now: Date; limit: number }): Promise<number> {
  assertParams(p.now, p.limit);
  const cutoff = new Date(p.now.getTime() - RETENTION_MS);
  const db = sqlOf(tx);
  // SKIP LOCKED leaves rows a concurrent retryDead holds for a later call; the outer re-check is
  // defense in depth so a row that left done/dead is never deleted.
  const result = await db
    // MATERIALIZED: a rescanned locking subquery skips rows this DELETE removed and overshoots limit.
    .with(
      (cte) => cte('candidates').materialized(),
      (qc) =>
        qc
          .selectFrom('jobs')
          .select('id')
          .where(purgeable(cutoff))
          .orderBy('finished_at')
          .limit(p.limit)
          .forUpdate('jobs')
          .skipLocked(),
    )
    .deleteFrom('jobs')
    .where('id', 'in', (eb) => eb.selectFrom('candidates').select('id'))
    .where(purgeable(cutoff))
    .executeTakeFirst();
  return Number(result.numDeletedRows);
}
