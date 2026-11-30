import { randomUUID } from 'node:crypto';
import { sql, type Expression, type ExpressionBuilder, type SqlBool } from 'kysely';
import type { Logger } from 'pino';
import { sqlOf, withTx, type Db, type Tx } from '#db/connection';
import type { Platform } from '#db/enums';
import type { DB, Json } from '#db/types';
import { PostCommit } from '#shared/post-commit';
import { metrics } from '#shared/metrics';
import { SEND_KINDS } from './kinds.ts';
import { markDead, type DeadReason } from './dead.ts';
import type { ClaimedJob, JobEnvelope } from './port.ts';

type Candidate = {
  id: string;
  status: string;
  attempts: number;
  maxAttempts: number;
};

type ClaimedRow = {
  id: string;
  kind: string;
  payload: Json;
  payload_v: number;
  account_id: string | null;
  attempts: number;
  max_attempts: number;
  lease_token: string;
  lease_until: Date;
  dedupe_key: string | null;
  first_released_at: Date | null;
  run_at: Date;
  created_at: Date;
};

type PayloadRead =
  { ok: true; envelope: JobEnvelope; body: unknown } | { ok: false; detail: string };

const PLATFORM: Platform = 'instagram';
const APP_ACCOUNT_ID = '*';
const GATED_SEND_STATES = ['paused_abuse', 'reauth_required'] as const;
const ENVELOPE_FIELDS = ['runId', 'waitId', 'accountId'] as const;
const EXHAUSTED_ERROR = 'lease expired at max_attempts';

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function assertParams(now: Date, limit: number, leaseMs: number): void {
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw new RangeError(`claim: limit must be a positive integer: ${String(limit)}`);
  }
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) {
    throw new RangeError(`claim: leaseMs must be a positive integer: ${String(leaseMs)}`);
  }
  if (!(now instanceof Date) || Number.isNaN(now.getTime())) {
    throw new RangeError(`claim: now must be a valid Date: ${String(now)}`);
  }
}

// Strict, unlike dead.ts: a job handed out with a guessed envelope would act on the wrong run.
function readPayload(payload: unknown): PayloadRead {
  if (!isRecord(payload) || !Object.hasOwn(payload, 'body')) {
    return { ok: false, detail: 'expected an object with envelope and body' };
  }
  const stored = payload['envelope'];
  if (!isRecord(stored)) return { ok: false, detail: 'envelope is not an object' };
  const envelope: JobEnvelope = {};
  for (const field of ENVELOPE_FIELDS) {
    const v = stored[field];
    if (v === undefined) continue;
    if (typeof v !== 'string') return { ok: false, detail: `envelope.${field} is not a string` };
    envelope[field] = v;
  }
  return { ok: true, envelope, body: payload['body'] };
}

function toClaimedJob(
  row: ClaimedRow,
  { envelope, body }: { envelope: JobEnvelope; body: unknown },
): ClaimedJob {
  return {
    id: row.id,
    kind: row.kind,
    body,
    payloadV: row.payload_v,
    envelope,
    accountId: row.account_id,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    leaseToken: row.lease_token,
    leaseUntil: row.lease_until,
    dedupeKey: row.dedupe_key,
    firstReleasedAt: row.first_released_at,
    runAt: row.run_at,
    createdAt: row.created_at,
  };
}

// Anti-join (ADR-0001/0005): a send job whose account has no row is still claimed.
function notPaused(now: Date) {
  return (eb: ExpressionBuilder<DB, 'jobs'>): Expression<SqlBool> => {
    const appPaused = eb.exists(
      eb
        .selectFrom('accounts')
        .select(sql.lit(1).as('one'))
        .where('accounts.platform', '=', PLATFORM)
        .where('accounts.account_id', '=', APP_ACCOUNT_ID)
        .where('accounts.sends_paused_until', '>', now),
    );
    const accountGated = eb.exists(
      eb
        .selectFrom('accounts')
        .select(sql.lit(1).as('one'))
        .where('accounts.platform', '=', PLATFORM)
        .whereRef('accounts.account_id', '=', 'jobs.account_id')
        .where((a) =>
          a.or([
            a('accounts.sends_paused_until', '>', now),
            a('accounts.send_state', 'in', GATED_SEND_STATES),
          ]),
        ),
    );
    return eb.not(
      eb.or([
        eb.and([eb('jobs.kind', 'in', SEND_KINDS), eb.or([appPaused, accountGated])]),
        eb.and([eb('jobs.kind', '=', 'subscription_check'), appPaused]),
      ]),
    );
  };
}

// Kysely builder form: .forUpdate('jobs').skipLocked() on each branch, so each keeps its partial
// index; FOR UPDATE is not allowed on the UNION itself, so up to 2 * limit rows stay locked.
async function lockCandidates(tx: Tx, now: Date, limit: number): Promise<Candidate[]> {
  const columns = ['id', 'status', 'attempts', 'max_attempts', 'priority', 'run_at'] as const;
  const rows = await sqlOf(tx)
    .with('queued_branch', (qc) =>
      qc
        .selectFrom('jobs')
        .select(columns)
        .where('status', '=', 'queued')
        .where('run_at', '<=', now)
        .where(notPaused(now))
        .orderBy('priority')
        .orderBy('run_at')
        .limit(limit)
        .forUpdate('jobs')
        .skipLocked(),
    )
    .with('reclaim_branch', (qc) =>
      qc
        .selectFrom('jobs')
        .select(columns)
        .where('status', '=', 'running')
        .where('lease_until', '<', now)
        .where(notPaused(now))
        .orderBy('priority')
        .orderBy('run_at')
        .limit(limit)
        .forUpdate('jobs')
        .skipLocked(),
    )
    .selectFrom('queued_branch')
    .selectAll()
    .unionAll((eb) => eb.selectFrom('reclaim_branch').selectAll())
    .orderBy('priority')
    .orderBy('run_at')
    .limit(limit)
    .execute();
  return rows.map((r) => ({
    id: r.id,
    status: r.status,
    attempts: r.attempts,
    maxAttempts: r.max_attempts,
  }));
}

async function lease(
  tx: Tx,
  candidates: readonly Candidate[],
  leaseUntil: Date,
): Promise<ClaimedRow[]> {
  const ids = candidates.map((c) => c.id);
  const tokens = candidates.map(() => randomUUID());
  const exhausted = candidates.map(isExhausted);
  // The rows are locked by lockCandidates; unnest pairs each id with its app-generated token.
  // Exhausted reclaims keep their attempts, so a dead-at-claim row stores the budget it used.
  const { rows } = await sql<ClaimedRow>`
    UPDATE jobs
    SET status = 'running', attempts = jobs.attempts + CASE WHEN v.exhausted THEN 0 ELSE 1 END,
      lease_token = v.token, lease_until = ${leaseUntil}
    FROM unnest(${ids}::uuid[], ${tokens}::uuid[], ${exhausted}::boolean[])
      AS v(id, token, exhausted)
    WHERE jobs.id = v.id
    RETURNING jobs.id, jobs.kind, jobs.payload, jobs.payload_v, jobs.account_id, jobs.attempts,
      jobs.max_attempts, jobs.lease_token, jobs.lease_until, jobs.dedupe_key,
      jobs.first_released_at, jobs.run_at, jobs.created_at
  `.execute(sqlOf(tx));
  return rows;
}

export async function claim(
  db: Db,
  { now, limit, leaseMs, log }: { now: Date; limit: number; leaseMs: number; log: Logger },
): Promise<ClaimedJob[]> {
  assertParams(now, limit, leaseMs);
  const leaseUntil = new Date(now.getTime() + leaseMs);
  const post = new PostCommit();

  const claimed = await withTx(db, async (tx) => {
    const candidates = await lockCandidates(tx, now, limit);
    if (candidates.length === 0) return [];
    const rows = await lease(tx, candidates, leaseUntil);
    const byId = new Map(rows.map((r) => [r.id, r]));

    const ctx = { now, log, post };
    const jobs: ClaimedJob[] = [];
    for (const c of candidates) {
      const row = byId.get(c.id);
      if (row === undefined) throw new Error(`claim: locked job ${c.id} was not leased`);
      const read = readPayload(row.payload);
      // Malformed wins over exhausted: the corrupt payload is the cause worth reporting.
      if (!read.ok) {
        const lastError = `claim: job ${row.id} has a malformed payload: ${read.detail}`;
        await markDeadAtClaim(tx, row, { reason: 'malformed_payload', lastError }, ctx);
        continue;
      }
      // Exhausted rows take the fresh lease too, so a failing mark is retried once per lease
      // rather than on every poll.
      if (isExhausted(c)) {
        await markDeadAtClaim(tx, row, { reason: 'max_attempts', lastError: EXHAUSTED_ERROR }, ctx);
        continue;
      }
      jobs.push(toClaimedJob(row, read));
    }
    return jobs;
  });

  post.flush();
  return claimed;
}

function isExhausted(c: Candidate): boolean {
  return c.status === 'running' && c.attempts >= c.maxAttempts;
}

// On failure the job stays running under its fresh lease; counter and dead line wait for commit.
async function markDeadAtClaim(
  tx: Tx,
  row: ClaimedRow,
  mark: { reason: DeadReason; lastError: string },
  ctx: { now: Date; log: Logger; post: PostCommit },
): Promise<void> {
  const base = { job_id: row.id, job_kind: row.kind, reason: mark.reason };
  try {
    const outcome = await markDead(
      tx,
      { id: row.id, leaseToken: row.lease_token },
      { ...mark, now: ctx.now },
    );
    if (outcome.dead === undefined) {
      ctx.log.warn(base, 'claim: job lost its lease before markDead');
      return;
    }
    const dead = outcome.dead;
    ctx.post.add(() => {
      metrics.jobsDeadTotal.inc({ kind: dead.kind, reason: dead.reason });
      ctx.log.error(
        {
          job_id: dead.id,
          job_kind: dead.kind,
          dedupe_key: dead.dedupeKey,
          ...(dead.envelope.runId === undefined ? {} : { run_id: dead.envelope.runId }),
          reason: dead.reason,
        },
        'job dead',
      );
    });
  } catch (err) {
    // markDead's savepoint already restored the transaction, so the rest of the batch proceeds.
    ctx.log.error({ ...base, err }, 'claim: markDead failed; job left running');
  }
}
