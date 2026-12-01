import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { enqueue } from '#jobs/enqueue';
import { createAutomation } from './automations.ts';
import {
  clearCancellationIntent,
  isCancellationPending,
  lockCancellationVersion,
} from './cancellation-intents.ts';
import { withTx } from './connection.ts';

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

async function queue(requestId: string, cutoff: Date): Promise<void> {
  await withTx(db.db, (tx) =>
    enqueue(tx, {
      kind: 'cancel_runs',
      body: { automationVersionId: versionId, requestId, requestedAt: cutoff.toISOString() },
      dedupeKey: `cancel:${versionId}:${requestId}`,
      accountId: 'acct',
      envelope: { accountId: 'acct' },
      now: at,
      runAt: at,
    }),
  );
}

describe('durable cancellation intents', () => {
  it('protects only pre-cutoff runs and persists while the job is dead', async () => {
    const cutoff = new Date(at.getTime() + 1000);
    await queue('first', cutoff);
    const pending = (createdAt: Date) =>
      withTx(db.db, (tx) => isCancellationPending(tx, { automationId, versionId, createdAt }));
    expect(await pending(at)).toBe(true);
    expect(await pending(cutoff)).toBe(false);
    await db.sql
      .updateTable('jobs')
      .set({ status: 'dead', finished_at: cutoff })
      .where('kind', '=', 'cancel_runs')
      .execute();
    expect(await pending(at)).toBe(true);
  });
  it('preserves another request when one intent completes', async () => {
    const first = new Date(at.getTime() + 1000);
    const second = new Date(at.getTime() + 2000);
    await queue('first', first);
    await queue('second', second);
    await withTx(db.db, (tx) =>
      clearCancellationIntent(tx, { versionId, requestId: 'first', requestedAt: first }),
    );
    expect(
      await withTx(db.db, (tx) =>
        isCancellationPending(tx, { automationId, versionId, createdAt: at }),
      ),
    ).toBe(true);
    expect(await db.sql.selectFrom('cancellation_intents').select('request_id').execute()).toEqual([
      { request_id: 'second' },
    ]);
  });
  it('rechecks the intent after a concurrent cancellation releases the automation lock', async () => {
    let locked: () => void = () => {
      throw new Error('lock signal not initialized');
    };
    let release: () => void = () => {
      throw new Error('release signal not initialized');
    };
    const acquired = new Promise<void>((resolve) => {
      locked = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const cutoff = new Date(at.getTime() + 1000);
    const writer = withTx(db.db, async (tx) => {
      await lockCancellationVersion(tx, versionId);
      locked();
      await gate;
      await enqueue(tx, {
        kind: 'cancel_runs',
        body: {
          automationVersionId: versionId,
          requestId: 'concurrent',
          requestedAt: cutoff.toISOString(),
        },
        dedupeKey: `cancel:${versionId}:concurrent`,
        accountId: 'acct',
        envelope: { accountId: 'acct' },
        now: at,
        runAt: at,
      });
    });
    await acquired;
    let resolved = false;
    const reader = withTx(db.db, (tx) =>
      isCancellationPending(tx, { automationId, versionId, createdAt: at }),
    ).then((result) => {
      resolved = true;
      return result;
    });
    try {
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(resolved).toBe(false);
    } finally {
      release();
    }
    await writer;
    expect(await reader).toBe(true);
  });
  it('rolls back enqueue and intent together', async () => {
    await expect(
      withTx(db.db, async (tx) => {
        await enqueue(tx, {
          kind: 'cancel_runs',
          body: {
            automationVersionId: versionId,
            requestId: 'rollback',
            requestedAt: at.toISOString(),
          },
          dedupeKey: `cancel:${versionId}:rollback`,
          accountId: 'acct',
          envelope: { accountId: 'acct' },
          now: at,
          runAt: at,
        });
        throw new Error('abort');
      }),
    ).rejects.toThrow('abort');
    expect(await db.sql.selectFrom('jobs').select('id').execute()).toEqual([]);
    expect(await db.sql.selectFrom('cancellation_intents').select('request_id').execute()).toEqual(
      [],
    );
  });
});
