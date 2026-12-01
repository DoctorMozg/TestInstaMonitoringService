import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { enqueue } from '#jobs/enqueue';
import { createAutomation, lockAutomationForShare } from './automations.ts';
import { isCancellationPending } from './cancellation-intents.ts';
import { withTx, type Tx } from './connection.ts';
import { insertRun } from './runs.ts';

const at = new Date('2026-01-01T00:00:00Z');
let db: TestDatabase;
let automationId: string;
let versionId: string;
beforeAll(async () => {
  db = await startTestDatabase();
});
afterAll(async () => {
  await (db as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await db.reset();
  automationId = randomUUID();
  versionId = randomUUID();
  await withTx(db.db, (tx) =>
    createAutomation(tx, {
      id: automationId,
      versionId,
      accountId: 'acct',
      name: 'a',
      definition: {},
      now: at,
    }),
  );
});
async function insert(tx: Tx, id: string, createdAt: Date): Promise<void> {
  await insertRun(tx, {
    id,
    automationId,
    automationVersionId: versionId,
    platform: 'instagram',
    accountId: 'acct',
    triggerCommentId: id,
    triggerParentCommentId: null,
    postId: 'post',
    contactIgsid: 'person',
    triggerAuthorId: 'person',
    triggerCommentAt: at,
    triggerKey: id,
    onceKey: null,
    now: createdAt,
  });
}
async function makeRun(createdAt: Date): Promise<string> {
  const id = randomUUID();
  await withTx(db.db, (tx) => insert(tx, id, createdAt));
  return id;
}
async function queue(): Promise<void> {
  await withTx(db.db, (tx) =>
    enqueue(tx, {
      kind: 'cancel_runs',
      body: { automationVersionId: versionId, requestId: 'req', requestedAt: at.toISOString() },
      dedupeKey: `cancel:${versionId}:req`,
      accountId: 'acct',
      envelope: { accountId: 'acct' },
      now: at,
      runAt: at,
    }),
  );
}
async function pending(runId: string): Promise<boolean> {
  return withTx(db.db, (tx) => isCancellationPending(tx, { automationId, versionId, runId }));
}
describe('cancellation ordering', () => {
  it('protects an existing run at the cutoff millisecond, but not a later run at the same millisecond', async () => {
    const before = await makeRun(at);
    await queue();
    const after = await makeRun(at);
    expect(await pending(before)).toBe(true);
    expect(await pending(after)).toBe(false);
  });
  it('includes a creator that holds the automation lock when cancellation begins', async () => {
    let acquired = (): void => {
      throw new Error('not initialized');
    };
    let release = (): void => {
      throw new Error('not initialized');
    };
    const ready = new Promise<void>((resolve) => {
      acquired = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const id = randomUUID();
    const creator = withTx(db.db, async (tx) => {
      await lockAutomationForShare(tx, automationId);
      acquired();
      await gate;
      await insert(tx, id, new Date(at.getTime() + 1000));
    });
    await ready;
    let queued = false;
    const cancellation = queue().then(() => {
      queued = true;
    });
    try {
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(queued).toBe(false);
    } finally {
      release();
    }
    await creator;
    await cancellation;
    expect(await pending(id)).toBe(true);
  });
});
