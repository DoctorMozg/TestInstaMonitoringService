import { sql, type Selectable } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import {
  PLATFORMS,
  PROMPT_KINDS,
  RUN_STATUSES,
  WAIT_END_REASONS,
  WAIT_STATUSES,
  type Platform,
  type PromptKind,
  type RunStatus,
  type WaitEndReason,
  type WaitStatus,
} from './enums.ts';
import type { UserKey } from './locks.ts';
import type { Waits } from './types.ts';

export type WaitRecord = {
  id: string;
  runId: string;
  stepId: string;
  platform: Platform;
  accountId: string;
  contactIgsid: string;
  promptKind: PromptKind;
  status: WaitStatus;
  queuedAt: Date | null;
  openedAt: Date | null;
  promptSentAt: Date | null;
  timeoutAt: Date | null;
  invalidCount: number;
  endReason: WaitEndReason | null;
};

export type QueuedWaitRecord = WaitRecord & { runStatus: RunStatus; triggerCommentAt: Date };

function oneOf<TValue extends string>(
  values: readonly TValue[],
  value: string,
  column: string,
  ref: string,
): TValue {
  const found = values.find((v) => v === value);
  if (found === undefined) {
    throw new Error(`${column} has unknown value: ${value} (${ref})`);
  }
  return found;
}

function toWait(row: Selectable<Waits>): WaitRecord {
  const ref = `wait ${row.id}`;
  return {
    id: row.id,
    runId: row.run_id,
    stepId: row.step_id,
    platform: oneOf(PLATFORMS, row.platform, 'waits.platform', ref),
    accountId: row.account_id,
    contactIgsid: row.contact_igsid,
    promptKind: oneOf(PROMPT_KINDS, row.prompt_kind, 'waits.prompt_kind', ref),
    status: oneOf(WAIT_STATUSES, row.status, 'waits.status', ref),
    queuedAt: row.queued_at,
    openedAt: row.opened_at,
    promptSentAt: row.prompt_sent_at,
    timeoutAt: row.timeout_at,
    invalidCount: row.invalid_count,
    endReason:
      row.end_reason === null
        ? null
        : oneOf(WAIT_END_REASONS, row.end_reason, 'waits.end_reason', ref),
  };
}

function assertValidDate(fn: string, name: string, value: Date): void {
  if (Number.isNaN(value.getTime())) {
    throw new RangeError(`${fn}: ${name} must be a valid Date: ${String(value)}`);
  }
}

// pg returns count(*) (int8) as a string.
function toCount(value: string | number | bigint, fn: string): number {
  const n = Number(value);
  if (!Number.isSafeInteger(n)) {
    throw new Error(`${fn}: count is not a safe integer: ${String(value)}`);
  }
  return n;
}

// Literals, not bind parameters: only a literal lets a generic plan prove a partial index predicate.
const OPEN = sql.lit('open');
const QUEUED = sql.lit('queued');

export async function insertWait(
  tx: Tx,
  p: {
    id: string;
    runId: string;
    stepId: string;
    key: UserKey;
    promptKind: PromptKind;
    status: 'open' | 'queued' | 'expired';
    endReason?: 'queue_full';
    now: Date;
  },
): Promise<WaitRecord> {
  const { status, endReason, now } = p;
  if (status === 'expired' && endReason !== 'queue_full') {
    throw new RangeError(
      `insertWait: an expired wait needs endReason queue_full: ${String(endReason)}`,
    );
  }
  if (status !== 'expired' && endReason !== undefined) {
    throw new RangeError(`insertWait: a ${status} wait takes no endReason: ${endReason}`);
  }
  assertValidDate('insertWait', 'now', now);
  // A second open wait on the key fails on waits_one_open_per_contact_key; callers pick open vs queued under lockUserKey.
  const row = await sqlOf(tx)
    .insertInto('waits')
    .values({
      id: p.id,
      run_id: p.runId,
      step_id: p.stepId,
      platform: p.key.platform,
      account_id: p.key.accountId,
      contact_igsid: p.key.igsid,
      prompt_kind: p.promptKind,
      status,
      queued_at: status === 'open' ? null : now,
      opened_at: status === 'open' ? now : null,
      prompt_sent_at: null,
      timeout_at: null,
      invalid_count: 0,
      end_reason: endReason ?? null,
    })
    .returningAll()
    .executeTakeFirstOrThrow();
  return toWait(row);
}

export async function getWait(tx: Tx, id: string): Promise<WaitRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('waits')
    .selectAll()
    .where('id', '=', id)
    .executeTakeFirst();
  return row === undefined ? null : toWait(row);
}

// Callers hold the user-key lock before taking the wait row lock.
export async function lockWait(tx: Tx, id: string): Promise<WaitRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('waits')
    .selectAll()
    .where('id', '=', id)
    .forUpdate()
    .executeTakeFirst();
  return row === undefined ? null : toWait(row);
}

export async function findOpenWait(tx: Tx, key: UserKey): Promise<WaitRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('waits')
    .selectAll()
    .where('platform', '=', key.platform)
    .where('account_id', '=', key.accountId)
    .where('contact_igsid', '=', key.igsid)
    .where('status', '=', OPEN)
    .executeTakeFirst();
  return row === undefined ? null : toWait(row);
}

export async function countQueued(tx: Tx, key: UserKey): Promise<number> {
  const { n } = await sqlOf(tx)
    .selectFrom('waits')
    .select((eb) => eb.fn.countAll().as('n'))
    .where('platform', '=', key.platform)
    .where('account_id', '=', key.accountId)
    .where('contact_igsid', '=', key.igsid)
    .where('status', '=', QUEUED)
    .executeTakeFirstOrThrow();
  return toCount(n, 'countQueued');
}

// Waits of cancelled runs stay in the list; the closer skips them using runStatus.
export async function listQueuedOldestFirst(tx: Tx, key: UserKey): Promise<QueuedWaitRecord[]> {
  const rows = await sqlOf(tx)
    .selectFrom('waits as w')
    .innerJoin('runs as r', 'r.id', 'w.run_id')
    .selectAll('w')
    .select(['r.status as run_status', 'r.trigger_comment_at'])
    .where('w.platform', '=', key.platform)
    .where('w.account_id', '=', key.accountId)
    .where('w.contact_igsid', '=', key.igsid)
    .where('w.status', '=', QUEUED)
    .orderBy('w.queued_at')
    .orderBy('w.id')
    .execute();
  return rows.map((row) => ({
    ...toWait(row),
    runStatus: oneOf(RUN_STATUSES, row.run_status, 'runs.status', `run ${row.run_id}`),
    triggerCommentAt: row.trigger_comment_at,
  }));
}

// Skip protected runs in SQL so a long cancellation queue is not loaded into memory.
export async function findPromotableQueued(tx: Tx, key: UserKey): Promise<WaitRecord | null> {
  const result = await sql<Selectable<Waits>>`
    SELECT w.* FROM waits AS w
    JOIN runs AS r ON r.id = w.run_id
    WHERE w.platform = ${key.platform} AND w.account_id = ${key.accountId}
      AND w.contact_igsid = ${key.igsid} AND w.status = 'queued' AND r.status = 'active'
      AND NOT EXISTS (
        SELECT 1 FROM cancellation_intents AS ci
        WHERE ci.automation_version_id = r.automation_version_id
          AND r.creation_seq <= ci.cutoff_seq
      )
    ORDER BY w.queued_at, w.id LIMIT 1
  `.execute(sqlOf(tx));
  const row = result.rows[0];
  return row === undefined ? null : toWait(row);
}

// From the wait state diagram in ADR-0002; queue_full is listed though only insertWait writes it today.
const WAIT_CLOSE_REASONS = {
  satisfied: ['answered'],
  timed_out: ['timed_out'],
  cancelled: ['cancelled'],
  expired: [
    'queue_full',
    'window_guard',
    'invalid_exhausted',
    'send_failed',
    'window_closed',
    'policy_migration',
  ],
} as const satisfies Record<
  'satisfied' | 'timed_out' | 'cancelled' | 'expired',
  readonly WaitEndReason[]
>;

export async function closeWaitCas(
  tx: Tx,
  p: {
    id: string;
    from: ReadonlyArray<'open' | 'queued'>;
    to: keyof typeof WAIT_CLOSE_REASONS;
    endReason: WaitEndReason;
  },
): Promise<WaitRecord | null> {
  if (p.from.length === 0) {
    throw new RangeError('closeWaitCas: from must name at least one status: []');
  }
  // hasOwn guards a runtime status outside the type, such as an inherited 'toString'.
  if (!Object.hasOwn(WAIT_CLOSE_REASONS, p.to)) {
    throw new RangeError(`closeWaitCas: unknown close status: ${String(p.to)}`);
  }
  const allowed: readonly WaitEndReason[] = WAIT_CLOSE_REASONS[p.to];
  if (!allowed.includes(p.endReason)) {
    throw new RangeError(`closeWaitCas: ${p.to} does not take endReason ${p.endReason}`);
  }
  const row = await sqlOf(tx)
    .updateTable('waits')
    .set({ status: p.to, end_reason: p.endReason })
    .where('id', '=', p.id)
    .where('status', 'in', p.from)
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toWait(row);
}

export async function openQueuedWait(
  tx: Tx,
  p: { id: string; now: Date },
): Promise<WaitRecord | null> {
  assertValidDate('openQueuedWait', 'now', p.now);
  // queued_at is kept so the wait's creation time survives promotion.
  const row = await sqlOf(tx)
    .updateTable('waits')
    .set({ status: 'open', opened_at: p.now })
    .where('id', '=', p.id)
    .where('status', '=', 'queued')
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toWait(row);
}

export async function setPromptSent(
  tx: Tx,
  p: { id: string; promptSentAt: Date; timeoutAt: Date },
): Promise<WaitRecord | null> {
  assertValidDate('setPromptSent', 'promptSentAt', p.promptSentAt);
  assertValidDate('setPromptSent', 'timeoutAt', p.timeoutAt);
  const row = await sqlOf(tx)
    .updateTable('waits')
    .set({ prompt_sent_at: p.promptSentAt, timeout_at: p.timeoutAt })
    .where('id', '=', p.id)
    .where('status', '=', 'open')
    .where('prompt_sent_at', 'is', null)
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toWait(row);
}

export async function incrementInvalid(tx: Tx, id: string): Promise<number | null> {
  const row = await sqlOf(tx)
    .updateTable('waits')
    .set((eb) => ({ invalid_count: eb('invalid_count', '+', 1) }))
    .where('id', '=', id)
    .where('status', '=', 'open')
    .returning('invalid_count')
    .executeTakeFirst();
  return row?.invalid_count ?? null;
}

// The result order is unspecified (UPDATE ... RETURNING).
export async function rekeyWaits(
  tx: Tx,
  p: { platform: Platform; accountId: string; oldIgsid: string; newIgsid: string },
): Promise<Array<{ id: string; runId: string }>> {
  const rows = await sqlOf(tx)
    .updateTable('waits')
    .set({ contact_igsid: p.newIgsid })
    .where('platform', '=', p.platform)
    .where('account_id', '=', p.accountId)
    .where('contact_igsid', '=', p.oldIgsid)
    // OR of equalities, not IN: each arm can then match its own partial index (BitmapOr).
    .where((eb) => eb.or([eb('status', '=', OPEN), eb('status', '=', QUEUED)]))
    .returning(['id', 'run_id'])
    .execute();
  return rows.map((row) => ({ id: row.id, runId: row.run_id }));
}

export async function listWaitsForRun(tx: Tx, runId: string): Promise<WaitRecord[]> {
  // Every insert sets exactly one of queued_at and opened_at, so the coalesce is the creation time.
  const rows = await sqlOf(tx)
    .selectFrom('waits')
    .selectAll()
    .where('run_id', '=', runId)
    .orderBy(sql`coalesce(queued_at, opened_at)`)
    .orderBy('id')
    .execute();
  return rows.map(toWait);
}

export async function listOpenWaitsForRunsOfVersion(
  tx: Tx,
  p: { automationVersionId: string; runIds: readonly string[] },
): Promise<WaitRecord[]> {
  // Kysely renders an empty list as `in ()`, which is invalid SQL.
  if (p.runIds.length === 0) return [];
  const rows = await sqlOf(tx)
    .selectFrom('waits as w')
    .innerJoin('runs as r', 'r.id', 'w.run_id')
    .selectAll('w')
    .where('r.automation_version_id', '=', p.automationVersionId)
    .where('w.run_id', 'in', p.runIds)
    .where('w.status', '=', 'open')
    .orderBy('w.opened_at')
    .orderBy('w.id')
    .execute();
  return rows.map(toWait);
}

// Not account-scoped: it feeds the global prompt_send_lag metric.
export async function countUnsentPromptsOlderThan(tx: Tx, cutoff: Date): Promise<number> {
  assertValidDate('countUnsentPromptsOlderThan', 'cutoff', cutoff);
  const { n } = await sqlOf(tx)
    .selectFrom('waits')
    .select((eb) => eb.fn.countAll().as('n'))
    .where('status', '=', OPEN)
    .where('prompt_sent_at', 'is', null)
    .where('opened_at', '<', cutoff)
    .executeTakeFirstOrThrow();
  return toCount(n, 'countUnsentPromptsOlderThan');
}
