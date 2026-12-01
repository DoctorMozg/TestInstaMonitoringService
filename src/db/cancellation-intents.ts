import { sql } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';

// The automation lock serializes creation of intents with promotion decisions.
export async function lockCancellationVersion(tx: Tx, versionId: string): Promise<void> {
  const result = await sql<{ id: string }>`
    SELECT a.id FROM automations AS a
    JOIN automation_versions AS v ON v.automation_id = a.id
    WHERE v.id = ${versionId}::uuid FOR UPDATE OF a
  `.execute(sqlOf(tx));
  if (result.rows.length === 0) throw new Error(`cancellation: missing version ${versionId}`);
}

export async function insertCancellationIntent(
  tx: Tx,
  p: { versionId: string; requestId: string; requestedAt: Date },
): Promise<void> {
  await sqlOf(tx)
    .insertInto('cancellation_intents')
    .values({
      automation_version_id: p.versionId,
      request_id: p.requestId,
      requested_at: p.requestedAt,
      cutoff_seq: sql<string>`(SELECT coalesce(max(creation_seq), 0) FROM runs WHERE automation_version_id = ${p.versionId}::uuid)`,
    })
    .execute();
}

export async function getCancellationCutoff(
  tx: Tx,
  p: { versionId: string; requestId: string; requestedAt: Date },
): Promise<string> {
  const row = await sqlOf(tx)
    .selectFrom('cancellation_intents')
    .select('cutoff_seq')
    .where('automation_version_id', '=', p.versionId)
    .where('request_id', '=', p.requestId)
    .where('requested_at', '=', p.requestedAt)
    .executeTakeFirst();
  if (row === undefined) throw new Error('cancellation: missing or mismatched intent');
  return row.cutoff_seq;
}

export async function clearCancellationIntent(
  tx: Tx,
  p: { versionId: string; requestId: string; requestedAt: Date },
): Promise<void> {
  const result = await sqlOf(tx)
    .deleteFrom('cancellation_intents')
    .where('automation_version_id', '=', p.versionId)
    .where('request_id', '=', p.requestId)
    .where('requested_at', '=', p.requestedAt)
    .executeTakeFirst();
  if (result.numDeletedRows !== 1n) throw new Error('cancellation: missing or mismatched intent');
}

export async function isCancellationPending(
  tx: Tx,
  p: { automationId: string; versionId: string; runId: string },
): Promise<boolean> {
  const db = sqlOf(tx);
  const automation = await db
    .selectFrom('automations')
    .select('id')
    .where('id', '=', p.automationId)
    .forShare()
    .executeTakeFirst();
  if (automation === undefined)
    throw new Error(`cancellation: missing automation ${p.automationId}`);
  const result = await sql<{ pending: boolean }>`
    SELECT EXISTS (
      SELECT 1 FROM cancellation_intents AS ci
      JOIN runs AS r ON r.id = ${p.runId}::uuid AND r.automation_version_id = ci.automation_version_id
      WHERE ci.automation_version_id = ${p.versionId}::uuid
        AND r.creation_seq <= ci.cutoff_seq
    ) AS pending
  `.execute(db);
  return result.rows[0]?.pending ?? false;
}
