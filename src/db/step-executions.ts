import type { Selectable } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import {
  CHANNELS,
  EXTERNAL_ID_KINDS,
  STEP_ERROR_CLASSES,
  STEP_EXECUTION_STATUSES,
  type Channel,
  type ExternalIdKind,
  type StepErrorClass,
  type StepExecutionStatus,
} from './enums.ts';
import type { StepExecutions } from './types.ts';

export type StepExecutionRecord = {
  id: string;
  runId: string;
  stepId: string;
  cursorSeq: number;
  sendKey: string;
  attempt: number;
  channel: Channel;
  status: StepExecutionStatus;
  startedAt: Date;
  finishedAt: Date | null;
  renderedTextHash: string | null;
  externalId: string | null;
  externalIdKind: ExternalIdKind | null;
  recipientIgsid: string | null;
  errorClass: StepErrorClass | null;
  errorCode: string | null;
};

export type NewAttempt = {
  id: string;
  runId: string;
  stepId: string;
  cursorSeq: number;
  sendKey: string;
  attempt: number;
  channel: Channel;
  renderedTextHash: string;
  now: Date;
};

// A guard failure can happen before any text is rendered (ADR-0005 step 1).
export type NewFailedGuard = Omit<NewAttempt, 'renderedTextHash'> & {
  renderedTextHash: string | null;
  errorClass: 'window_closed' | 'expired';
};

const FINISH_STATUSES = ['succeeded', 'failed', 'unknown'] as const;
const GUARD_ERROR_CLASSES = ['window_closed', 'expired'] as const;

function isOneOf<T extends string>(values: readonly T[], value: string): value is T {
  return values.some((v) => v === value);
}

function oneOf<T extends string>(
  values: readonly T[],
  value: string,
  column: string,
  id: string,
): T {
  const match = values.find((v) => v === value);
  if (match === undefined) {
    throw new TypeError(`${column} has unknown value ${value} for step execution ${id}`);
  }
  return match;
}

function toStepExecutionRecord(row: Selectable<StepExecutions>): StepExecutionRecord {
  return {
    id: row.id,
    runId: row.run_id,
    stepId: row.step_id,
    cursorSeq: row.cursor_seq,
    sendKey: row.send_key,
    attempt: row.attempt,
    channel: oneOf(CHANNELS, row.channel, 'step_executions.channel', row.id),
    status: oneOf(STEP_EXECUTION_STATUSES, row.status, 'step_executions.status', row.id),
    startedAt: row.started_at,
    finishedAt: row.finished_at,
    renderedTextHash: row.rendered_text_hash,
    externalId: row.external_id,
    externalIdKind:
      row.external_id_kind === null
        ? null
        : oneOf(
            EXTERNAL_ID_KINDS,
            row.external_id_kind,
            'step_executions.external_id_kind',
            row.id,
          ),
    recipientIgsid: row.recipient_igsid,
    errorClass:
      row.error_class === null
        ? null
        : oneOf(STEP_ERROR_CLASSES, row.error_class, 'step_executions.error_class', row.id),
    errorCode: row.error_code,
  };
}

export async function insertInFlight(tx: Tx, a: NewAttempt): Promise<void> {
  await sqlOf(tx)
    .insertInto('step_executions')
    .values({
      id: a.id,
      run_id: a.runId,
      step_id: a.stepId,
      cursor_seq: a.cursorSeq,
      send_key: a.sendKey,
      attempt: a.attempt,
      channel: a.channel,
      status: 'in_flight',
      started_at: a.now,
      rendered_text_hash: a.renderedTextHash,
    })
    .execute();
}

export async function insertFailedGuard(tx: Tx, a: NewFailedGuard): Promise<void> {
  // The DB CHECK accepts every error class; only these two mean "guard failed, nothing sent".
  if (!isOneOf(GUARD_ERROR_CLASSES, a.errorClass)) {
    throw new RangeError(
      `insertFailedGuard: errorClass must be window_closed or expired: ${String(a.errorClass)}`,
    );
  }
  await sqlOf(tx)
    .insertInto('step_executions')
    .values({
      id: a.id,
      run_id: a.runId,
      step_id: a.stepId,
      cursor_seq: a.cursorSeq,
      send_key: a.sendKey,
      attempt: a.attempt,
      channel: a.channel,
      status: 'failed',
      started_at: a.now,
      finished_at: a.now,
      rendered_text_hash: a.renderedTextHash,
      error_class: a.errorClass,
    })
    .execute();
}

export async function finishAttempt(
  tx: Tx,
  p: {
    id: string;
    status: 'succeeded' | 'failed' | 'unknown';
    externalId?: string | null;
    externalIdKind?: ExternalIdKind | null;
    recipientIgsid?: string | null;
    errorClass?: StepErrorClass | null;
    errorCode?: string | null;
    now: Date;
  },
): Promise<boolean> {
  // The DB CHECK would accept in_flight, which would reopen the fence instead of closing it.
  if (!isOneOf(FINISH_STATUSES, p.status)) {
    throw new RangeError(
      `finishAttempt: status must be succeeded, failed or unknown: ${String(p.status)}`,
    );
  }
  const result = await sqlOf(tx)
    .updateTable('step_executions')
    .set({
      status: p.status,
      finished_at: p.now,
      external_id: p.externalId ?? null,
      external_id_kind: p.externalIdKind ?? null,
      recipient_igsid: p.recipientIgsid ?? null,
      error_class: p.errorClass ?? null,
      error_code: p.errorCode ?? null,
    })
    .where('id', '=', p.id)
    .where('status', '=', 'in_flight')
    .executeTakeFirst();
  return result.numUpdatedRows > 0n;
}

// error_class and error_code stay as written, so the ambiguity evidence survives the promotion.
export async function markUnknownSucceeded(
  tx: Tx,
  p: { id: string; externalId: string | null; externalIdKind: ExternalIdKind | null; now: Date },
): Promise<boolean> {
  const result = await sqlOf(tx)
    .updateTable('step_executions')
    .set({
      status: 'succeeded',
      external_id: p.externalId,
      external_id_kind: p.externalIdKind,
      finished_at: p.now,
    })
    .where('id', '=', p.id)
    .where('status', '=', 'unknown')
    .executeTakeFirst();
  return result.numUpdatedRows > 0n;
}

export async function markInFlightUnknown(tx: Tx, p: { id: string; now: Date }): Promise<boolean> {
  const result = await sqlOf(tx)
    .updateTable('step_executions')
    .set({ status: 'unknown', finished_at: p.now })
    .where('id', '=', p.id)
    .where('status', '=', 'in_flight')
    .executeTakeFirst();
  return result.numUpdatedRows > 0n;
}

export async function latestBySendKey(
  tx: Tx,
  sendKey: string,
): Promise<StepExecutionRecord | null> {
  const row = await sqlOf(tx)
    .selectFrom('step_executions')
    .selectAll()
    .where('send_key', '=', sendKey)
    .orderBy('attempt', 'desc')
    .orderBy('started_at', 'desc')
    .orderBy('id', 'desc')
    .limit(1)
    .executeTakeFirst();
  return row === undefined ? null : toStepExecutionRecord(row);
}

export async function earliestUnknownAttemptStart(tx: Tx, sendKey: string): Promise<Date | null> {
  if (sendKey === '')
    throw new RangeError('earliestUnknownAttemptStart: sendKey must not be empty');
  const row = await sqlOf(tx)
    .selectFrom('step_executions')
    .select((eb) => eb.fn.min<Date | null>('started_at').as('earliest'))
    .where('send_key', '=', sendKey)
    .where('status', '=', 'unknown')
    .executeTakeFirstOrThrow();
  return row.earliest;
}

export async function earliestAttemptStart(
  tx: Tx,
  p: { runId: string; cursorSeq: number },
): Promise<Date | null> {
  const row = await sqlOf(tx)
    .selectFrom('step_executions')
    .select((eb) => eb.fn.min<Date | null>('started_at').as('earliest'))
    .where('run_id', '=', p.runId)
    .where('cursor_seq', '=', p.cursorSeq)
    .executeTakeFirstOrThrow();
  return row.earliest;
}

export async function countUnknownForStep(
  tx: Tx,
  p: { runId: string; stepId: string; cursorSeq: number },
): Promise<number> {
  // Counted by step across send keys: ADR-0005 allows one resend without evidence per step.
  const row = await sqlOf(tx)
    .selectFrom('step_executions')
    .select((eb) => eb.fn.countAll<string>().as('n'))
    .where('run_id', '=', p.runId)
    .where('step_id', '=', p.stepId)
    .where('cursor_seq', '=', p.cursorSeq)
    .where('status', '=', 'unknown')
    .executeTakeFirstOrThrow();
  return Number(row.n);
}
