import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createAutomation } from './automations.ts';
import { withTx } from './connection.ts';
import { insertRun } from './runs.ts';
import { recordDeadReplyUnknown } from './step-outcomes.ts';

const now = new Date('2026-01-01T00:00:00Z');
let db: TestDatabase;
let runId: string;
beforeAll(async () => {
  db = await startTestDatabase();
});
afterAll(async () => {
  await (db as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await db.reset();
  runId = randomUUID();
  const automationId = randomUUID();
  const versionId = randomUUID();
  await withTx(db.db, async (tx) => {
    await createAutomation(tx, {
      id: automationId,
      versionId,
      accountId: 'acct',
      name: 'test',
      definition: {},
      now,
    });
    await insertRun(tx, {
      id: runId,
      automationId,
      automationVersionId: versionId,
      platform: 'instagram',
      accountId: 'acct',
      triggerCommentId: 'comment',
      triggerParentCommentId: null,
      postId: 'post',
      contactIgsid: 'person',
      triggerAuthorId: 'person',
      triggerCommentAt: now,
      triggerKey: 'trigger',
      onceKey: null,
      now,
    });
  });
});

describe('explicit step outcome records', () => {
  it('is idempotent for the same run, cursor, step and send key', async () => {
    const outcome = { runId, cursorSeq: 0, stepId: 'ack', sendKey: `step:${runId}:0`, now };
    await withTx(db.db, async (tx) => {
      await recordDeadReplyUnknown(tx, outcome);
      await recordDeadReplyUnknown(tx, outcome);
    });
    expect(
      await db.sql.selectFrom('step_outcomes').selectAll().where('run_id', '=', runId).execute(),
    ).toHaveLength(1);
  });
  it('rejects a conflicting outcome and preserves the first row', async () => {
    const outcome = { runId, cursorSeq: 0, stepId: 'ack', sendKey: `step:${runId}:0`, now };
    await withTx(db.db, (tx) => recordDeadReplyUnknown(tx, outcome));
    await expect(
      withTx(db.db, (tx) => recordDeadReplyUnknown(tx, { ...outcome, stepId: 'other' })),
    ).rejects.toThrow('conflicting outcome');
    expect(
      await db.sql
        .selectFrom('step_outcomes')
        .select('step_id')
        .where('run_id', '=', runId)
        .executeTakeFirstOrThrow(),
    ).toEqual({ step_id: 'ack' });
  });
  it('rolls back the outcome when its transaction fails', async () => {
    await expect(
      withTx(db.db, async (tx) => {
        await recordDeadReplyUnknown(tx, {
          runId,
          cursorSeq: 0,
          stepId: 'ack',
          sendKey: `step:${runId}:0`,
          now,
        });
        throw new Error('rollback');
      }),
    ).rejects.toThrow('rollback');
    expect(
      await db.sql.selectFrom('step_outcomes').selectAll().where('run_id', '=', runId).execute(),
    ).toEqual([]);
  });
});

describe('step outcome database constraints', () => {
  it.each([
    { cursor_seq: -1 },
    { reason: 'invalid' },
    { send_key: '' },
    { status: 'failed' },
    { step_id: '' },
  ])('rejects invalid outcome fields %s', async (bad) => {
    await expect(
      db.sql
        .insertInto('step_outcomes')
        .values({
          run_id: runId,
          cursor_seq: 0,
          step_id: 'ack',
          send_key: `step:${runId}:0`,
          status: 'unknown',
          reason: 'dead_reply_comment',
          recorded_at: now,
          ...bad,
        })
        .execute(),
    ).rejects.toMatchObject({ code: '23514' });
  });
});
