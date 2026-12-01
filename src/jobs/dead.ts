import { sql } from 'kysely';
import { sqlOf, type Tx } from '#db/connection';
import type { Json } from '#db/types';
import { PostCommit } from '#shared/post-commit';
import { DEAD_REASONS, KIND_SPECS, isSendKind, type JobKind } from './kinds.ts';
import type {
  DeadJobInfo,
  DeadJobView,
  FencedResult,
  JobEnvelope,
  JobLease,
  OnDeadHook,
} from './port.ts';

export type DeadReason = (typeof DEAD_REASONS)[number];

type MarkDeadOutcome = { result: FencedResult; dead?: DeadJobInfo & { reason: DeadReason } };

const ENVELOPE_FIELDS = ['runId', 'waitId', 'accountId'] as const;

export type OnDeadRegistry = ReadonlyMap<string, OnDeadHook>;

export function createOnDeadRegistry(): Map<JobKind, OnDeadHook> {
  return new Map();
}

function assertValidDate(fn: string, name: string, value: Date): void {
  if (Number.isNaN(value.getTime())) {
    throw new RangeError(`${fn}: ${name} must be a valid Date: ${String(value)}`);
  }
}

// Tolerant on purpose: a job that died on an unreadable payload must still reach dead (ADR-0001).
function toEnvelope(value: unknown): JobEnvelope {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return {};
  const record = value as Record<string, unknown>;
  const envelope: JobEnvelope = {};
  for (const field of ENVELOPE_FIELDS) {
    const v = record[field];
    if (typeof v === 'string') envelope[field] = v;
  }
  return envelope;
}

export function registerOnDead(
  onDeadHooks: Map<JobKind, OnDeadHook>,
  kind: JobKind,
  hook: OnDeadHook,
): void {
  if (!Object.hasOwn(KIND_SPECS, kind)) {
    throw new RangeError(`registerOnDead: unknown kind "${kind}"`);
  }
  if (typeof hook !== 'function') {
    throw new TypeError(`registerOnDead: hook for ${kind} must be a function`);
  }
  if (onDeadHooks.has(kind)) {
    throw new Error(`registerOnDead: kind ${kind} already has an onDead hook`);
  }
  onDeadHooks.set(kind, hook);
}

export async function markDead(
  tx: Tx,
  lease: JobLease,
  p: { reason: DeadReason; lastError: string; now: Date; hooks: OnDeadRegistry; post: PostCommit },
): Promise<MarkDeadOutcome> {
  if (!(DEAD_REASONS as readonly string[]).includes(p.reason)) {
    throw new RangeError(`markDead: unknown reason "${p.reason}"`);
  }
  if (typeof p.lastError !== 'string') {
    throw new TypeError(`markDead: lastError must be a string: ${String(p.lastError)}`);
  }
  assertValidDate('markDead', 'now', p.now);
  const q = sqlOf(tx);
  // The caller's transaction stays usable after a failure, so a batch caller (claim) can isolate
  // one job's failing hook; the rollback undoes both the mark and the hook's writes.
  await sql`SAVEPOINT mark_dead`.execute(q);
  const hookPost = new PostCommit();
  try {
    const outcome = await markAndSettle(tx, lease, p, hookPost);
    // Inside the try: a hook that swallowed a SQL error leaves RELEASE failing, which must roll back.
    await sql`RELEASE SAVEPOINT mark_dead`.execute(q);
    p.post.add(() => hookPost.flush());
    return outcome;
  } catch (err) {
    await sql`ROLLBACK TO SAVEPOINT mark_dead`.execute(q);
    await sql`RELEASE SAVEPOINT mark_dead`.execute(q);
    throw err;
  }
}

async function markAndSettle(
  tx: Tx,
  lease: JobLease,
  p: { reason: DeadReason; lastError: string; now: Date; hooks: OnDeadRegistry },
  post: PostCommit,
): Promise<MarkDeadOutcome> {
  const row = await sqlOf(tx)
    .updateTable('jobs')
    .set({
      status: 'dead',
      attempt_started: false,
      finished_at: p.now,
      last_error: p.lastError,
      lease_token: null,
      lease_until: null,
    })
    .where('id', '=', lease.id)
    .where('lease_token', '=', lease.leaseToken)
    .where('status', '=', 'running')
    .returning(['id', 'kind', 'dedupe_key', 'account_id'])
    .returning(sql<Json | null>`payload -> 'envelope'`.as('envelope'))
    .executeTakeFirst();
  if (row === undefined) return { result: 'lease_lost' };

  const info: DeadJobInfo = {
    id: row.id,
    kind: row.kind,
    dedupeKey: row.dedupe_key,
    envelope: toEnvelope(row.envelope),
    accountId: row.account_id,
    lastError: p.lastError,
  };
  // Looked up at mark time, so a hook registered after the job was enqueued still runs.
  const hook = p.hooks.get(row.kind);
  // Only onDead settles a send job's step, wait and run, and retryDead refuses send kinds, so a
  // missing hook must fail loudly; the savepoint rollback keeps the job running.
  if (hook === undefined && isSendKind(row.kind)) {
    throw new Error(
      `markDead: no onDead hook registered for send kind ${row.kind} (job ${row.id})`,
    );
  }
  // A copy, so a hook cannot change the info handed back to the caller.
  if (hook !== undefined) await hook(tx, { ...info, envelope: { ...info.envelope } }, p.now, post);
  return { result: 'ok', dead: { ...info, reason: p.reason } };
}

export async function listDead(
  tx: Tx,
  accountId: string,
  page: { limit: number; after?: { createdAt: Date; id: string } },
): Promise<DeadJobView[]> {
  const { limit, after } = page;
  if (accountId === '') {
    throw new RangeError(`listDead: accountId must be a non-empty string: "${accountId}"`);
  }
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new RangeError(`listDead: limit must be a positive integer: ${String(limit)}`);
  }
  if (after !== undefined) assertValidDate('listDead', 'after.createdAt', after.createdAt);

  let query = sqlOf(tx)
    .selectFrom('jobs')
    .select([
      'id',
      'kind',
      'dedupe_key',
      'account_id',
      'attempts',
      'last_error',
      'created_at',
      'finished_at',
    ])
    .where('status', '=', 'dead')
    .where('account_id', '=', accountId)
    // subscription_check is internal maintenance watched by its own alert.
    .where('kind', '<>', 'subscription_check');
  if (after !== undefined) {
    query = query.where((eb) =>
      eb(eb.refTuple('created_at', 'id'), '<', eb.tuple(after.createdAt, after.id)),
    );
  }
  const rows = await query
    .orderBy('created_at', 'desc')
    .orderBy('id', 'desc')
    .limit(limit)
    .execute();
  return rows.map((row) => ({
    id: row.id,
    kind: row.kind,
    dedupeKey: row.dedupe_key,
    accountId: row.account_id,
    attempts: row.attempts,
    lastError: row.last_error,
    createdAt: row.created_at,
    finishedAt: row.finished_at,
  }));
}

export async function retryDead(
  tx: Tx,
  p: { id: string; accountId: string | null; now: Date },
): Promise<'retried' | 'not_found' | 'send_kind_refused'> {
  assertValidDate('retryDead', 'now', p.now);
  if (p.accountId === '') {
    throw new RangeError(
      `retryDead: accountId must be a non-empty string or null: "${p.accountId}"`,
    );
  }
  const db = sqlOf(tx);
  let query = db
    .selectFrom('jobs')
    .select('kind')
    .where('id', '=', p.id)
    .where('status', '=', 'dead');
  // A null accountId is the operator scope and reaches every dead row.
  if (p.accountId !== null) query = query.where('account_id', '=', p.accountId);
  // FOR UPDATE makes a concurrent retry wait, re-check status = 'dead' and come back not_found.
  const row = await query.forUpdate().executeTakeFirst();
  if (row === undefined) return 'not_found';
  // onDead already settled the step, so a resend is never automatic.
  if (isSendKind(row.kind)) return 'send_kind_refused';

  await db
    .updateTable('jobs')
    .set({
      status: 'queued',
      attempt_started: false,
      attempts: 0,
      run_at: p.now,
      first_released_at: null,
      last_error: null,
      finished_at: null,
      lease_token: null,
      lease_until: null,
    })
    .where('id', '=', p.id)
    .where('status', '=', 'dead')
    .execute();
  return 'retried';
}
