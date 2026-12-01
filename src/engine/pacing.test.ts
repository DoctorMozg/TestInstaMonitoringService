import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { apply1996, getAccount, resume, takeToken, upsertAccountOnPublish } from '#db/accounts';
import { withTx } from '#db/connection';
import { SEND_STATES } from '#db/enums';
import type { PauseAction } from '#platform/port/errors';

const T0 = new Date('2026-01-01T00:00:00Z');
const buckets = { prCapacity: 20, prRefillPerHour: 3600, sendCapacity: 20, sendRefillPerSecond: 2 };
const HALF_DAY = 86400000;
let db: TestDatabase;
beforeAll(async () => {
  db = await startTestDatabase();
});
afterAll(async () => {
  await (db as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await db.reset();
  await withTx(db.db, (tx) =>
    upsertAccountOnPublish(tx, { id: randomUUID(), accountId: 'account', now: T0, buckets }),
  );
});

describe('ADR-0005 pacing', () => {
  it('zeroes buckets on resume and refills at half rate for 24 hours', async () => {
    await withTx(db.db, (tx) =>
      resume(tx, { accountId: 'account', now: T0, halfRateMs: HALF_DAY }),
    );
    const initial = await withTx(db.db, (tx) => getAccount(tx, 'account'));
    expect(initial?.prTokens).toBe(0);
    expect(initial?.sendTokens).toBe(0);
    const take = (bucket: 'pr' | 'send', ms: number) =>
      withTx(db.db, (tx) =>
        takeToken(tx, {
          accountId: 'account',
          bucket,
          now: new Date(T0.getTime() + ms),
          buckets,
          inactiveRescheduleMs: 60000,
        }),
      );
    expect((await take('pr', 1000)).ok).toBe(false);
    expect((await take('pr', 2000)).ok).toBe(true);
    expect((await take('send', 1000)).ok).toBe(true);
    expect((await take('send', 1000)).ok).toBe(false);
  });
  it.each([1, 900001])('escalates a repeated 1996 warning at offset %s', async (ms) => {
    const first = await withTx(db.db, (tx) =>
      apply1996(tx, { accountId: 'account', now: T0, pauseMs: 900000, halfRateMs: HALF_DAY }),
    );
    const second = await withTx(db.db, (tx) =>
      apply1996(tx, {
        accountId: 'account',
        now: new Date(T0.getTime() + ms),
        pauseMs: 900000,
        halfRateMs: HALF_DAY,
      }),
    );
    expect(first).toBe('paused');
    expect(second).toBe('escalated');
    expect((await withTx(db.db, (tx) => getAccount(tx, 'account')))?.sendState).toBe(
      'paused_abuse',
    );
  });
  it('keeps port state actions in the database state set', () => {
    const classification = {
      pause_account: 'other',
      pause_app: 'other',
      pause_1996: 'other',
      paused_abuse: 'state',
      reauth_required: 'state',
    } as const satisfies Record<NonNullable<PauseAction>, 'state' | 'other'>;
    const actions = Object.entries(classification)
      .filter(([, kind]) => kind === 'state')
      .map(([action]) => action);
    expect(actions.every((action) => (SEND_STATES as readonly string[]).includes(action))).toBe(
      true,
    );
  });
});
