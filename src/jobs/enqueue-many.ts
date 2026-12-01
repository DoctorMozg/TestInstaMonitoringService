import { randomUUID } from 'node:crypto';
import { sql } from 'kysely';
import { sqlOf, type Tx } from '#db/connection';
import { KIND_SPECS, isSendKind, type JobKind } from './kinds.ts';
import type { JobEnvelope, NewJob } from './port.ts';

type JobRow = {
  id: string;
  kind: JobKind;
  payload: { envelope: JobEnvelope; body: unknown };
  payload_v: number;
  account_id: string | null;
  priority: number;
  max_attempts: number;
  dedupe_key: string;
  run_at: Date;
  created_at: Date;
  ord: number;
};

// JSON.stringify turns an Invalid Date into null, which would only surface as a vague NOT NULL error.
function assertValidDate(field: string, value: unknown, where: string): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new RangeError(`enqueueMany: invalid ${field} for ${where}: expected a valid Date`);
  }
}

function toRow(job: NewJob, ord: number): JobRow {
  const label = `jobs[${String(ord)}]`;
  const kind = job.kind;
  if (!Object.hasOwn(KIND_SPECS, kind)) {
    throw new RangeError(`enqueueMany: unknown kind "${String(kind)}" at ${label}`);
  }
  if (kind === 'cancel_runs') {
    throw new RangeError('enqueueMany: cancel_runs requires enqueue for its cancellation intent');
  }
  const spec = KIND_SPECS[kind];
  const dedupeKey = job.dedupeKey;
  if (dedupeKey === '') {
    throw new RangeError(`enqueueMany: empty dedupeKey for ${kind} at ${label}`);
  }
  const where = `job "${dedupeKey}" at ${label}`;
  // The DB CHECK rejects this too, but only after the round trip and with a vague constraint name.
  if (isSendKind(kind) && job.accountId === null) {
    throw new RangeError(`enqueueMany: send kind ${kind} ${where} has no accountId`);
  }
  const payloadV = job.payloadV ?? spec.currentPayloadV;
  const schema = spec.bodySchemas[payloadV];
  if (schema === undefined) {
    throw new RangeError(
      `enqueueMany: no body schema for ${kind} payload_v ${String(payloadV)} (${where})`,
    );
  }
  const parsed = schema.safeParse(job.body);
  if (!parsed.success) {
    // Paths and codes only: Zod messages can quote the offending body values.
    const issues = parsed.error.issues
      .map((issue) => `${issue.path.map(String).join('.')}: ${issue.code}`)
      .join(', ');
    throw new TypeError(
      `enqueueMany: body of ${kind} v${String(payloadV)} ${where} fails its schema: ${issues}`,
    );
  }
  assertValidDate('runAt', job.runAt, where);
  assertValidDate('now', job.now, where);
  return {
    id: randomUUID(),
    kind,
    payload: { envelope: job.envelope, body: parsed.data },
    payload_v: payloadV,
    account_id: job.accountId,
    priority: spec.priority,
    max_attempts: spec.maxAttempts,
    dedupe_key: dedupeKey,
    run_at: job.runAt,
    created_at: job.now,
    ord,
  };
}

export async function enqueueMany(tx: Tx, jobs: readonly NewJob[]): Promise<{ inserted: number }> {
  if (jobs.length === 0) return { inserted: 0 };
  const rows = jobs.map((job, i) => toRow(job, i));
  // ADR-0001: a fixed key order keeps concurrent producers from deadlocking; ord makes in-batch ties first-wins.
  const { rows: out } = await sql<{ id: string }>`
    INSERT INTO jobs
      (id, kind, payload, payload_v, account_id, priority, run_at, max_attempts, status, dedupe_key, created_at)
    SELECT id, kind, payload, payload_v, account_id, priority, run_at, max_attempts, 'queued', dedupe_key, created_at
    FROM jsonb_to_recordset(CAST(${JSON.stringify(rows)} AS jsonb)) AS t(
      id uuid, kind text, payload jsonb, payload_v int, account_id text, priority int,
      run_at timestamptz, max_attempts int, dedupe_key text, created_at timestamptz, ord int
    )
    ORDER BY dedupe_key, ord
    ON CONFLICT (dedupe_key) DO NOTHING
    RETURNING id
  `.execute(sqlOf(tx));
  return { inserted: out.length };
}
