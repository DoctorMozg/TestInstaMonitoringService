import { randomUUID } from 'node:crypto';
import { sql, type RawBuilder } from 'kysely';
import { sqlOf, type Tx } from '#db/connection';
import type { Json } from '#db/types';
import { insertCancellationIntent, lockCancellationVersion } from '#db/cancellation-intents';
import { KIND_SPECS, isSendKind } from './kinds.ts';
import type { EnqueueResult, NewJob } from './port.ts';

// pg would send a JS array as a Postgres array literal, so the payload goes over as JSON text.
function jsonb(value: unknown): RawBuilder<Json> {
  return sql<Json>`CAST(${JSON.stringify(value)} AS jsonb)`;
}

function assertValidDate(name: string, value: Date): void {
  if (Number.isNaN(value.getTime())) {
    throw new RangeError(`enqueue: ${name} must be a valid Date: ${String(value)}`);
  }
}

function stringField(value: unknown, field: string): string | undefined {
  if (typeof value !== 'object' || value === null) return undefined;
  const v: unknown = (value as Record<string, unknown>)[field];
  return typeof v === 'string' ? v : undefined;
}

// Both copies are optional, but when both are present they must name the same row.
function assertEnvelopeMatchesBody(job: NewJob, body: unknown): void {
  for (const field of ['runId', 'waitId'] as const) {
    const fromEnvelope = job.envelope[field];
    const fromBody = stringField(body, field);
    if (fromEnvelope !== undefined && fromBody !== undefined && fromEnvelope !== fromBody) {
      throw new RangeError(
        `enqueue: body.${field} ${fromBody} does not match envelope.${field} ${fromEnvelope}`,
      );
    }
  }
}

export async function enqueue(tx: Tx, job: NewJob): Promise<EnqueueResult> {
  if (!Object.hasOwn(KIND_SPECS, job.kind)) {
    throw new RangeError(`enqueue: unknown kind "${job.kind}"`);
  }
  const spec = KIND_SPECS[job.kind];
  assertValidDate('runAt', job.runAt);
  assertValidDate('now', job.now);
  // Untyped callers could pass null, which ON CONFLICT never matches, silently skipping dedupe.
  if (typeof job.dedupeKey !== 'string' || job.dedupeKey === '') {
    throw new RangeError(
      `enqueue: dedupeKey must be a non-empty string: "${String(job.dedupeKey)}"`,
    );
  }
  if (isSendKind(job.kind) && (job.accountId === null || job.accountId === '')) {
    throw new RangeError(
      `enqueue: send kind ${job.kind} needs an accountId: ${JSON.stringify(job.accountId)}`,
    );
  }
  // The account_id column is the source of truth; the envelope copy may be omitted but never disagree.
  if (job.envelope.accountId !== undefined && job.envelope.accountId !== job.accountId) {
    throw new RangeError(
      `enqueue: accountId ${String(job.accountId)} does not match envelope.accountId ${job.envelope.accountId}`,
    );
  }

  const payloadV = job.payloadV ?? spec.currentPayloadV;
  if (!Number.isSafeInteger(payloadV) || payloadV < 1) {
    throw new RangeError(`enqueue: payloadV must be a positive integer: ${String(payloadV)}`);
  }
  const schema = spec.bodySchemas[payloadV];
  if (schema === undefined) {
    throw new RangeError(`enqueue: no body schema for ${job.kind} payload_v ${String(payloadV)}`);
  }
  const parsed = schema.safeParse(job.body);
  if (!parsed.success) {
    // Paths and codes only: field values may be user data.
    const issues = parsed.error.issues
      .map((i) => `${i.path.map(String).join('.') || '(root)'} ${i.code}`)
      .join('; ');
    throw new TypeError(
      `enqueue: body does not match ${job.kind} payload_v ${String(payloadV)}: ${issues}`,
    );
  }
  assertEnvelopeMatchesBody(job, parsed.data);

  const versionId =
    job.kind === 'cancel_runs' ? stringField(parsed.data, 'automationVersionId') : undefined;
  const requestId = job.kind === 'cancel_runs' ? stringField(parsed.data, 'requestId') : undefined;
  const requestedAt =
    job.kind === 'cancel_runs' ? stringField(parsed.data, 'requestedAt') : undefined;
  if (job.kind === 'cancel_runs') {
    if (versionId === undefined || requestId === undefined || requestedAt === undefined)
      throw new Error('enqueue: missing cancellation intent fields');
    await lockCancellationVersion(tx, versionId);
  }

  // Naming dedupe_key keeps a conflict on any other unique key (the id primary key) loud;
  // ON CONFLICT DO NOTHING never absorbs CHECK violations anyway.
  const row = await sqlOf(tx)
    .insertInto('jobs')
    .values({
      id: randomUUID(),
      kind: job.kind,
      payload: jsonb({ envelope: job.envelope, body: parsed.data }),
      payload_v: payloadV,
      account_id: job.accountId,
      first_released_at: null,
      priority: spec.priority,
      run_at: job.runAt,
      attempts: 0,
      max_attempts: spec.maxAttempts,
      status: 'queued',
      lease_token: null,
      lease_until: null,
      dedupe_key: job.dedupeKey,
      last_error: null,
      created_at: job.now,
      finished_at: null,
    })
    .onConflict((oc) => oc.column('dedupe_key').doNothing())
    .returning('id')
    .executeTakeFirst();
  if (
    row !== undefined &&
    versionId !== undefined &&
    requestId !== undefined &&
    requestedAt !== undefined
  ) {
    await insertCancellationIntent(tx, {
      versionId,
      requestId,
      requestedAt: new Date(requestedAt),
    });
  }
  return row === undefined ? { status: 'already_enqueued' } : { status: 'enqueued', id: row.id };
}
