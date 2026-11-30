import { sql } from 'kysely';
import { sqlOf, type Tx } from '#db/connection';
import { JOB_KINDS, type JobKind } from './kinds.ts';

export async function liveJobsOfVersion(tx: Tx, kind: JobKind, payloadV: number): Promise<number> {
  if (!JOB_KINDS.includes(kind)) {
    throw new RangeError(`liveJobsOfVersion: unknown kind "${String(kind)}"`);
  }
  if (!Number.isSafeInteger(payloadV) || payloadV < 1) {
    throw new RangeError(
      `liveJobsOfVersion: payloadV must be a positive integer: ${String(payloadV)}`,
    );
  }
  // pg returns count(*) as a bigint string; the cast keeps it a JS number.
  const row = await sqlOf(tx)
    .selectFrom('jobs')
    .select(sql<number>`count(*)::int`.as('live'))
    .where('kind', '=', kind)
    .where('payload_v', '=', payloadV)
    .where('status', 'in', ['queued', 'running'])
    .executeTakeFirstOrThrow();
  return row.live;
}
