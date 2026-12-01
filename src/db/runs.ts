import { sql, type Selectable } from 'kysely';
import { isSerializationFailure, sqlOf, type Tx } from './connection.ts';
import {
  PLATFORMS,
  RUN_END_REASONS,
  RUN_STATUSES,
  RUN_STATUS_REASONS,
  type Platform,
  type RunEndReason,
  type RunStatus,
} from './enums.ts';
import type { Json, Runs } from './types.ts';

export type RunRecord = {
  id: string;
  automationId: string;
  automationVersionId: string;
  platform: Platform;
  accountId: string;
  triggerCommentId: string;
  triggerParentCommentId: string | null;
  postId: string;
  contactIgsid: string;
  triggerAuthorId: string;
  triggerCommentAt: Date;
  triggerKey: string;
  onceKey: string | null;
  cursor: number;
  cursorSeq: number;
  version: number;
  status: RunStatus;
  endReason: RunEndReason | null;
  endedAt: Date | null;
  context: Record<string, unknown>;
  contextRedactedAt: Date | null;
  createdAt: Date;
};

export type NewRun = {
  id: string;
  automationId: string;
  automationVersionId: string;
  platform: Platform;
  accountId: string;
  triggerCommentId: string;
  triggerParentCommentId: string | null;
  postId: string;
  contactIgsid: string;
  triggerAuthorId: string;
  triggerCommentAt: Date;
  triggerKey: string;
  onceKey: string | null;
  // Written to created_at.
  now: Date;
};

// A literal, not a bind parameter: only a literal lets a generic plan prove runs_active_version_idx.
const ACTIVE = sql.lit('active');

function oneOf<T extends string>(
  values: readonly T[],
  value: string,
  column: string,
  id: string,
): T {
  const match = values.find((v) => v === value);
  if (match === undefined)
    throw new TypeError(`${column} has unknown value ${value} for run ${id}`);
  return match;
}

function toRunRecord(row: Selectable<Runs>): RunRecord {
  const { context } = row;
  if (typeof context !== 'object' || context === null || Array.isArray(context)) {
    throw new TypeError(`runs.context is not an object for run ${row.id}`);
  }
  return {
    id: row.id,
    automationId: row.automation_id,
    automationVersionId: row.automation_version_id,
    platform: oneOf(PLATFORMS, row.platform, 'runs.platform', row.id),
    accountId: row.account_id,
    triggerCommentId: row.trigger_comment_id,
    triggerParentCommentId: row.trigger_parent_comment_id,
    postId: row.post_id,
    contactIgsid: row.contact_igsid,
    triggerAuthorId: row.trigger_author_id,
    triggerCommentAt: row.trigger_comment_at,
    triggerKey: row.trigger_key,
    onceKey: row.once_key,
    cursor: row.cursor,
    cursorSeq: row.cursor_seq,
    version: row.version,
    status: oneOf(RUN_STATUSES, row.status, 'runs.status', row.id),
    endReason:
      row.end_reason === null
        ? null
        : oneOf(RUN_END_REASONS, row.end_reason, 'runs.end_reason', row.id),
    endedAt: row.ended_at,
    context,
    contextRedactedAt: row.context_redacted_at,
    createdAt: row.created_at,
  };
}

// The savepoint keeps the caller's transaction committable after a 40001; under READ COMMITTED
// a lost CAS normally returns 0 rows instead.
async function casOrNull(
  tx: Tx,
  run: () => Promise<Selectable<Runs> | undefined>,
): Promise<RunRecord | null> {
  const q = sqlOf(tx);
  await sql`SAVEPOINT run_cas`.execute(q);
  let row: Selectable<Runs> | undefined;
  try {
    row = await run();
  } catch (err) {
    if (!isSerializationFailure(err)) throw err;
    await sql`ROLLBACK TO SAVEPOINT run_cas`.execute(q);
    await sql`RELEASE SAVEPOINT run_cas`.execute(q);
    return null;
  }
  await sql`RELEASE SAVEPOINT run_cas`.execute(q);
  return row === undefined ? null : toRunRecord(row);
}

export async function insertRun(tx: Tx, run: NewRun): Promise<RunRecord | null> {
  // Allocate the sequence only after serializing against disable and intent creation.
  await sqlOf(tx)
    .selectFrom('automations')
    .select('id')
    .where('id', '=', run.automationId)
    .forShare()
    .executeTakeFirst();
  // No conflict target, so a duplicate trigger_key and a duplicate once_key both dedupe.
  const row = await sqlOf(tx)
    .insertInto('runs')
    .values({
      id: run.id,
      automation_id: run.automationId,
      automation_version_id: run.automationVersionId,
      platform: run.platform,
      account_id: run.accountId,
      trigger_comment_id: run.triggerCommentId,
      trigger_parent_comment_id: run.triggerParentCommentId,
      post_id: run.postId,
      contact_igsid: run.contactIgsid,
      trigger_author_id: run.triggerAuthorId,
      trigger_comment_at: run.triggerCommentAt,
      trigger_key: run.triggerKey,
      once_key: run.onceKey,
      cursor: 0,
      cursor_seq: 0,
      version: 0,
      status: 'active',
      created_at: run.now,
    })
    .onConflict((oc) => oc.doNothing())
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toRunRecord(row);
}

export async function getRun(tx: Tx, id: string): Promise<RunRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('runs')
    .selectAll()
    .where('id', '=', id)
    .executeTakeFirst();
  return row === undefined ? null : toRunRecord(row);
}

// Serialize a send decision with cancellation and cursor transitions.
export async function lockRun(tx: Tx, id: string): Promise<RunRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('runs')
    .selectAll()
    .where('id', '=', id)
    .forUpdate()
    .executeTakeFirst();
  return row === undefined ? null : toRunRecord(row);
}

export async function advanceRun(
  tx: Tx,
  p: {
    id: string;
    expectedVersion: number;
    nextCursor: number;
    contextSet?: { key: string; value: string };
  },
): Promise<RunRecord | null> {
  if (!Number.isSafeInteger(p.nextCursor) || p.nextCursor < 0) {
    throw new RangeError(
      `advanceRun: nextCursor must be a non-negative integer: ${String(p.nextCursor)}`,
    );
  }
  const { contextSet } = p;
  return casOrNull(tx, () =>
    sqlOf(tx)
      .updateTable('runs')
      .set((eb) => ({
        cursor: p.nextCursor,
        cursor_seq: eb('cursor_seq', '+', 1),
        version: eb('version', '+', 1),
        // An ARRAY path parameter keeps keys containing , " { } \ as one top-level key.
        ...(contextSet === undefined
          ? {}
          : {
              context: sql<Json>`jsonb_set(context, ARRAY[${contextSet.key}::text], to_jsonb(${contextSet.value}::text))`,
            }),
      }))
      .where('id', '=', p.id)
      .where('version', '=', p.expectedVersion)
      // An ended run keeps its last version, so a caller holding it is stopped only by the status.
      .where('status', '=', ACTIVE)
      .returningAll()
      .executeTakeFirst(),
  );
}

export async function endRun(
  tx: Tx,
  p: {
    id: string;
    expectedVersion: number;
    status: 'ended' | 'failed' | 'cancelled';
    endReason: RunEndReason;
    now: Date;
  },
): Promise<RunRecord | null> {
  // hasOwn guards a runtime status outside the type, such as 'active'.
  const allowed: readonly RunEndReason[] = Object.hasOwn(RUN_STATUS_REASONS, p.status)
    ? RUN_STATUS_REASONS[p.status]
    : [];
  if (!allowed.includes(p.endReason)) {
    throw new RangeError(`endRun: end reason ${p.endReason} is not allowed for status ${p.status}`);
  }
  return casOrNull(tx, () =>
    sqlOf(tx)
      .updateTable('runs')
      .set((eb) => ({
        cursor_seq: eb('cursor_seq', '+', 1),
        version: eb('version', '+', 1),
        status: p.status,
        end_reason: p.endReason,
        ended_at: p.now,
      }))
      .where('id', '=', p.id)
      .where('version', '=', p.expectedVersion)
      // The pairing CHECK cannot see the old row, so only this fence keeps ended_at, ADR-0007's
      // retention start, from being rewritten.
      .where('status', '=', ACTIVE)
      .returningAll()
      .executeTakeFirst(),
  );
}

// The contact is not cursor state and the wait opener holds the user lock, so no version bump.
// No status fence: the contact never changes how an ended run behaves.
export async function setRunContact(tx: Tx, runId: string, contactIgsid: string): Promise<void> {
  const result = await sqlOf(tx)
    .updateTable('runs')
    .set({ contact_igsid: contactIgsid })
    .where('id', '=', runId)
    .executeTakeFirst();
  // Runs are never deleted, so a missing one is a caller bug.
  if (result.numUpdatedRows === 0n) throw new Error(`setRunContact: no run with id ${runId}`);
}

// No status fence: it runs in ADR-0002's send-success transaction, where a throw on an ended run
// would roll back the send's bookkeeping.
export async function rekeyRunsContact(
  tx: Tx,
  runIds: readonly string[],
  newIgsid: string,
): Promise<void> {
  // Kysely renders an empty list as `in ()`, which Postgres rejects.
  if (runIds.length === 0) return;
  const ids = [...new Set(runIds)];
  const result = await sqlOf(tx)
    .updateTable('runs')
    .set({ contact_igsid: newIgsid })
    .where('id', 'in', ids)
    .executeTakeFirst();
  // Runs are never deleted, so a missing one is a caller bug, as in setRunContact.
  if (result.numUpdatedRows !== BigInt(ids.length)) {
    throw new Error(
      `rekeyRunsContact: updated ${String(result.numUpdatedRows)} of ${String(ids.length)} runs`,
    );
  }
}

export async function listLiveRunsOfVersion(
  tx: Tx,
  p: { automationVersionId: string; cutoffSeq: string; limit: number },
): Promise<RunRecord[]> {
  if (!Number.isSafeInteger(p.limit) || p.limit < 1) {
    throw new RangeError(
      `listLiveRunsOfVersion: limit must be a positive integer: ${String(p.limit)}`,
    );
  }
  const query = sqlOf(tx)
    .selectFrom('runs')
    .selectAll()
    .where('status', '=', ACTIVE)
    .where('automation_version_id', '=', p.automationVersionId)
    .where('creation_seq', '<=', p.cutoffSeq);
  const rows = await query.orderBy('created_at').orderBy('id').limit(p.limit).execute();
  return rows.map(toRunRecord);
}

export async function countLiveRunsOfVersion(
  tx: Tx,
  p: { automationVersionId: string; cutoffSeq: string },
): Promise<number> {
  const query = sqlOf(tx)
    .selectFrom('runs')
    .select((eb) => eb.fn.countAll<string>().as('n'))
    .where('status', '=', ACTIVE)
    .where('automation_version_id', '=', p.automationVersionId)
    .where('creation_seq', '<=', p.cutoffSeq);
  const { n } = await query.executeTakeFirstOrThrow();
  return Number(n);
}
