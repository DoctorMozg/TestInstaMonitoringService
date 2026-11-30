import { sql } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';

function assertDate(fn: string, field: string, d: Date): void {
  if (!(d instanceof Date) || Number.isNaN(d.getTime())) {
    throw new RangeError(`${fn}: ${field} must be a valid Date: ${String(d)}`);
  }
}

// A redelivered echo webhook carries the same mid, so the first stored row wins.
export async function insertEcho(
  tx: Tx,
  p: {
    id: string;
    mid: string;
    accountId: string;
    recipientIgsid: string;
    textHash: string;
    sentAt: Date;
  },
): Promise<void> {
  assertDate('insertEcho', 'sentAt', p.sentAt);
  await sqlOf(tx)
    .insertInto('outbound_echoes')
    .values({
      id: p.id,
      mid: p.mid,
      account_id: p.accountId,
      recipient_igsid: p.recipientIgsid,
      text_hash: p.textHash,
      sent_at: p.sentAt,
      claimed_by_step_execution_id: null,
    })
    .onConflict((oc) => oc.column('mid').doNothing())
    .execute();
}

// SKIP LOCKED lets a concurrent reconcile pass over an echo another transaction is claiming.
export async function claimMatchingEcho(
  tx: Tx,
  p: {
    accountId: string;
    recipientIgsid: string;
    textHash: string;
    sentAtFrom: Date;
    stepExecutionId: string;
  },
): Promise<{ mid: string } | null> {
  assertDate('claimMatchingEcho', 'sentAtFrom', p.sentAtFrom);
  const { rows } = await sql<{ mid: string }>`
    WITH candidate AS (
      SELECT id FROM outbound_echoes
      WHERE account_id = ${p.accountId}
        AND recipient_igsid = ${p.recipientIgsid}
        AND text_hash = ${p.textHash}
        AND sent_at >= ${p.sentAtFrom}
        AND claimed_by_step_execution_id IS NULL
      ORDER BY sent_at, id
      LIMIT 1
      FOR UPDATE SKIP LOCKED
    )
    UPDATE outbound_echoes e
    SET claimed_by_step_execution_id = ${p.stepExecutionId}
    FROM candidate
    WHERE e.id = candidate.id
    RETURNING e.mid
  `.execute(sqlOf(tx));
  const row = rows[0];
  return row === undefined ? null : { mid: row.mid };
}
