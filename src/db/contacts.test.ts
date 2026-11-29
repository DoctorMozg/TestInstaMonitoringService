import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { withTx, type Tx } from './connection.ts';
import { getLastInboundAt, insertAlias, resolveAlias, upsertInboundContact } from './contacts.ts';
import type { UserKey } from './locks.ts';

const ADR_0008_ROW_4_FOLLOW_ON =
  'ADR-0008 follow-on, row 4: "an out-of-order DM does not move `last_inbound_at` back"';
const ADR_0002_ALIAS =
  'ADR-0002: "inserts the alias with `ON CONFLICT DO NOTHING` (if a different `igsid` is already stored for that `comment_author_id`, it keeps the stored one"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:01:00.000Z');
const T2 = new Date('2026-01-01T00:02:00.000Z');
const T3 = new Date('2026-01-01T00:03:00.000Z');
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const KEY: UserKey = { platform: 'instagram', accountId: ACCT_A, igsid: 'u-1' };

let tdb: TestDatabase;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function upsert(key: UserKey, lastInboundAt: Date, id: string = randomUUID()): Promise<void> {
  return inTx((tx) => upsertInboundContact(tx, { id, key, lastInboundAt }));
}

function lastInbound(key: UserKey): Promise<Date | null> {
  return inTx((tx) => getLastInboundAt(tx, key));
}

describe(`${ADR_0008_ROW_4_FOLLOW_ON}`, () => {
  it('an older DM after a newer one leaves last_inbound_at at the newer time', async () => {
    const id1 = randomUUID();

    await upsert(KEY, T2, id1);
    await upsert(KEY, T1);
    expect(await lastInbound(KEY)).toEqual(T2);

    await upsert(KEY, T3);
    expect(await lastInbound(KEY)).toEqual(T3);

    const rows = await tdb.sql
      .selectFrom('contacts')
      .select('id')
      .where('platform', '=', KEY.platform)
      .where('account_id', '=', KEY.accountId)
      .where('igsid', '=', KEY.igsid)
      .execute();
    expect(rows).toEqual([{ id: id1 }]);
  });

  it('the upsert fills a NULL last_inbound_at and keeps contacts apart per account and igsid', async () => {
    await tdb.sql
      .insertInto('contacts')
      .values({
        id: randomUUID(),
        platform: 'instagram',
        account_id: ACCT_A,
        igsid: 'u-1',
        last_inbound_at: null,
      })
      .execute();
    expect(await lastInbound(KEY)).toBeNull();

    // greatest() ignores NULL, so the first inbound time replaces it.
    await upsert(KEY, T1);
    expect(await lastInbound(KEY)).toEqual(T1);

    const otherAccount: UserKey = { ...KEY, accountId: ACCT_B };
    await upsert(otherAccount, T0);
    expect(await lastInbound(otherAccount)).toEqual(T0);
    expect(await lastInbound(KEY)).toEqual(T1);
    expect(await lastInbound({ ...KEY, igsid: 'u-unknown' })).toBeNull();
  });

  it('upsertInboundContact rejects an invalid lastInboundAt', async () => {
    const rejected = upsert(KEY, new Date(Number.NaN));

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow('upsertInboundContact');
    expect(await lastInbound(KEY)).toBeNull();
  });
});

describe(`${ADR_0002_ALIAS}`, () => {
  it('insertAlias on a conflict returns the stored alias and igsid without raising', async () => {
    const id1 = randomUUID();
    const first = await inTx((tx) =>
      insertAlias(tx, {
        id: id1,
        platform: 'instagram',
        accountId: ACCT_A,
        commentAuthorId: 'c-1',
        igsid: 'ig-1',
      }),
    );
    expect(first).toEqual({ inserted: true, aliasId: id1 });

    await inTx(async (tx) => {
      const conflict = await insertAlias(tx, {
        id: randomUUID(),
        platform: 'instagram',
        accountId: ACCT_A,
        commentAuthorId: 'c-1',
        igsid: 'ig-2',
      });
      expect(conflict).toEqual({ inserted: false, aliasId: id1, storedIgsid: 'ig-1' });
      // A follow-up read in the same tx proves the conflict did not abort it.
      expect(
        await resolveAlias(tx, {
          platform: 'instagram',
          accountId: ACCT_A,
          commentAuthorId: 'c-1',
        }),
      ).toBe('ig-1');
    });

    const id3 = randomUUID();
    const otherAccount = await inTx((tx) =>
      insertAlias(tx, {
        id: id3,
        platform: 'instagram',
        accountId: ACCT_B,
        commentAuthorId: 'c-1',
        igsid: 'ig-3',
      }),
    );
    expect(otherAccount).toEqual({ inserted: true, aliasId: id3 });
    expect(
      await inTx((tx) =>
        resolveAlias(tx, { platform: 'instagram', accountId: ACCT_B, commentAuthorId: 'c-1' }),
      ),
    ).toBe('ig-3');
    expect(
      await inTx((tx) =>
        resolveAlias(tx, {
          platform: 'instagram',
          accountId: ACCT_A,
          commentAuthorId: 'c-unknown',
        }),
      ),
    ).toBeNull();
  });
});
