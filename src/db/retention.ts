import { sql } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import type { Json } from './types.ts';

// Each statement touches at most `limit` rows so ingest never waits behind a long delete (ADR-0001).
type Batch = { before: Date; limit: number };

const REDACTED = '[redacted]';
// A literal, not a bind parameter: only a literal lets a generic plan use the partial unmatched index.
const UNMATCHED = sql.lit('unmatched');

function assertBatch(fn: string, limit: number, dates: Record<string, Date>): void {
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new RangeError(`${fn}: limit must be a positive integer: ${String(limit)}`);
  }
  for (const [field, d] of Object.entries(dates)) {
    if (!(d instanceof Date) || Number.isNaN(d.getTime())) {
      throw new RangeError(`${fn}: ${field} must be a valid Date: ${String(d)}`);
    }
  }
}

// Counts from received_at whatever routed_at says; unmatched rows are leads, redacted instead.
export async function deleteOldInboxEvents(tx: Tx, p: Batch): Promise<number> {
  assertBatch('deleteOldInboxEvents', p.limit, { before: p.before });
  const db = sqlOf(tx);
  const result = await db
    .deleteFrom('inbox_events')
    // Recheck eligibility after waiting on a row changed by another transaction.
    .where('received_at', '<', p.before)
    .where((eb) => eb('routing_outcome', 'is distinct from', UNMATCHED))
    .where(
      'id',
      'in',
      db
        .selectFrom('inbox_events')
        .select('id')
        .where('received_at', '<', p.before)
        // A plain <> would also drop rows whose outcome is still NULL.
        .where((eb) => eb('routing_outcome', 'is distinct from', UNMATCHED))
        .orderBy('received_at')
        .limit(p.limit),
    )
    .executeTakeFirst();
  return Number(result.numDeletedRows);
}

export async function redactUnmatched(tx: Tx, p: Batch & { now: Date }): Promise<number> {
  assertBatch('redactUnmatched', p.limit, { before: p.before, now: p.now });
  const db = sqlOf(tx);
  const result = await db
    .updateTable('inbox_events')
    .set({
      payload: sql<Json>`CAST(${JSON.stringify({ text: REDACTED })} AS jsonb)`,
      redacted_at: p.now,
    })
    .where('routing_outcome', '=', UNMATCHED)
    .where('redacted_at', 'is', null)
    .where('received_at', '<', p.before)
    .where(
      'id',
      'in',
      db
        .selectFrom('inbox_events')
        .select('id')
        .where('routing_outcome', '=', UNMATCHED)
        .where('redacted_at', 'is', null)
        .where('received_at', '<', p.before)
        .orderBy('received_at')
        .limit(p.limit),
    )
    .executeTakeFirst();
  return Number(result.numUpdatedRows);
}

export async function redactRunContexts(
  tx: Tx,
  p: { endedBefore: Date; limit: number; now: Date },
): Promise<number> {
  assertBatch('redactRunContexts', p.limit, { endedBefore: p.endedBefore, now: p.now });
  const db = sqlOf(tx);
  const result = await db
    .updateTable('runs')
    .set({
      // jsonb_object_agg over no keys yields NULL, so an empty context stays '{}'.
      context: sql<Json>`COALESCE(
        (SELECT jsonb_object_agg(k.key, to_jsonb(${REDACTED}::text)) FROM jsonb_object_keys(context) AS k(key)),
        '{}'::jsonb
      )`,
      context_redacted_at: p.now,
    })
    .where('ended_at', '<', p.endedBefore)
    .where('context_redacted_at', 'is', null)
    .where('ended_at', 'is not', null)
    .where(
      'id',
      'in',
      db
        .selectFrom('runs')
        .select('id')
        .where('ended_at', '<', p.endedBefore)
        .where('context_redacted_at', 'is', null)
        .where('ended_at', 'is not', null)
        .orderBy('ended_at')
        .limit(p.limit),
    )
    .executeTakeFirst();
  return Number(result.numUpdatedRows);
}

export async function deleteOldEchoes(tx: Tx, p: Batch): Promise<number> {
  assertBatch('deleteOldEchoes', p.limit, { before: p.before });
  const db = sqlOf(tx);
  const result = await db
    .deleteFrom('outbound_echoes')
    .where('sent_at', '<', p.before)
    .where(
      'id',
      'in',
      db
        .selectFrom('outbound_echoes')
        .select('id')
        .where('sent_at', '<', p.before)
        .orderBy('sent_at')
        .limit(p.limit),
    )
    .executeTakeFirst();
  return Number(result.numDeletedRows);
}
