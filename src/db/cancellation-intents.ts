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
    })
    .execute();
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
  p: { automationId: string; versionId: string; createdAt: Date },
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
  const intent = await db
    .selectFrom('cancellation_intents')
    .select('request_id')
    .where('automation_version_id', '=', p.versionId)
    .where('requested_at', '>', p.createdAt)
    .limit(1)
    .executeTakeFirst();
  return intent !== undefined;
}
