import { sqlOf, type Tx } from './connection.ts';

export interface DeadReplyOutcome {
  runId: string;
  cursorSeq: number;
  stepId: string;
  sendKey: string;
  now: Date;
}

export async function recordDeadReplyUnknown(tx: Tx, p: DeadReplyOutcome): Promise<void> {
  if (p.runId === '' || p.stepId === '' || p.sendKey === '') {
    throw new RangeError('recordDeadReplyUnknown: runId, stepId and sendKey must be non-empty');
  }
  if (!Number.isSafeInteger(p.cursorSeq) || p.cursorSeq < 0) {
    throw new RangeError(`recordDeadReplyUnknown: invalid cursorSeq ${String(p.cursorSeq)}`);
  }
  if (!(p.now instanceof Date) || Number.isNaN(p.now.getTime())) {
    throw new RangeError('recordDeadReplyUnknown: now must be a valid date');
  }
  const db = sqlOf(tx);
  const inserted = await db
    .insertInto('step_outcomes')
    .values({
      run_id: p.runId,
      cursor_seq: p.cursorSeq,
      step_id: p.stepId,
      send_key: p.sendKey,
      status: 'unknown',
      reason: 'dead_reply_comment',
      recorded_at: p.now,
    })
    .onConflict((oc) => oc.columns(['run_id', 'cursor_seq']).doNothing())
    .returning('run_id')
    .executeTakeFirst();
  if (inserted !== undefined) return;
  const existing = await db
    .selectFrom('step_outcomes')
    .select(['step_id', 'send_key', 'status', 'reason'])
    .where('run_id', '=', p.runId)
    .where('cursor_seq', '=', p.cursorSeq)
    .executeTakeFirstOrThrow();
  if (
    existing.step_id !== p.stepId ||
    existing.send_key !== p.sendKey ||
    existing.status !== 'unknown' ||
    existing.reason !== 'dead_reply_comment'
  ) {
    throw new Error(
      `recordDeadReplyUnknown: conflicting outcome for run ${p.runId} cursor ${String(p.cursorSeq)}`,
    );
  }
}
