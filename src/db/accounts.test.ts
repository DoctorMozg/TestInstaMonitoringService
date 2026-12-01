import { randomUUID } from 'node:crypto';
import type { Insertable } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import {
  apply1996,
  getAccount,
  getSendState,
  isAppPaused,
  listActiveAccountIds,
  markAbuse,
  markReauthRequired,
  offboard,
  pauseAccountUntil,
  pauseAppUntil,
  resume,
  takeToken,
  upsertAccountOnPublish,
  type AccountRecord,
  type BucketConfig,
} from './accounts.ts';
import { withTx, type Tx } from './connection.ts';
import type { SendState } from './enums.ts';
import type { Accounts } from './types.ts';

const ADR_0008_ROW_4 =
  'ADR-0008 row 4: "`INSERT ... ON CONFLICT (platform, account_id) DO NOTHING`, so a publish never resets buckets or pause state"';
const ADR_0005_CONCURRENT =
  'ADR-0005: "Two concurrent workers take tokens from one bucket, for each bucket: total sends never exceed it"';
const ADR_0005_LAGGING = 'ADR-0005: "`greatest` keeps a lagging worker clock from removing tokens"';
const ADR_0005_REFILL =
  'ADR-0005: "`pr_tokens` (capacity 20, refill 700/h) and `send_tokens` (capacity 10, refill 2/s)" ... "both refill rates are halved for 24 h (`rate_factor`, `rate_until`)"';
const ADR_0005_NO_ROW =
  'ADR-0005: "No row means no token or a pause: `reschedule(run_at)` to the next refill, or to the pause end, or +5 min when `send_state <> \'active\'`"';
const ADR_0005_NO_ACCOUNT =
  'ADR-0005: "A send for an account with no `accounts` row fails `permanent` with an alert and does not reschedule"';
const ADR_0005_APP_PAUSE =
  'ADR-0005: "Codes 4 and 341 pause every account through the `\'*\'` row, including on a fresh database where the first migration seeded it"';
const ADR_0005_STAR_ROW =
  'ADR-0005: "account listings, resume and `subscription_check` exclude it, and only `sends_paused_until` is ever written on it"';
const ADR_0005_RATE_LIMITED =
  'ADR-0005: "set `accounts.sends_paused_until` from `estimated_time_to_regain_access` (default 5 min)"';
const ADR_0005_ALERTS =
  'ADR-0005: "Alerts fire when an account enters `paused_abuse` or `reauth_required`"';
const ADR_0005_1996 =
  'ADR-0005: "613/1996 pauses 15 min, halves the refill, and a second one within 24 h pauses the account"';
const ADR_0005_RESUME =
  'ADR-0005: "Resume and the timed 1996 resume zero both buckets; all three send kinds drain at half rate for 24 h"';
const ADR_0005_OFFBOARD =
  'ADR-0005: "Offboarding ... sets `send_state = offboarded`" ... "resume makes it `active`"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const SECOND_MS = 1_000;
const MINUTE_MS = 60_000;
const HOUR_MS = 3_600_000;
const PAUSE_MS = 15 * MINUTE_MS;
const HALF_RATE_MS = 24 * HOUR_MS;
const INACTIVE_MS = 5 * MINUTE_MS;
const BUCKETS: BucketConfig = {
  prCapacity: 20,
  prRefillPerHour: 700,
  sendCapacity: 10,
  sendRefillPerSecond: 2,
};
// Each refill delay is ceil(1000 / rate) ms: the wait for one token at that per-second rate.
const PR_REFILL_MS = 5143;
const PR_HALF_RATE_REFILL_MS = 10286;
const SEND_REFILL_MS = 500;
const SEND_HALF_RATE_REFILL_MS = 1000;
const APP_ACCOUNT_ID = '*';
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const ACCT_C = 'acct-c';
const ACCT_MISSING = 'acct-missing';
const GATED_STATES = [
  'paused_abuse',
  'reauth_required',
  'offboarded',
] as const satisfies readonly SendState[];

function at(ms: number): Date {
  return new Date(T0.getTime() + ms);
}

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

async function seed(
  accountId: string,
  overrides: Partial<Insertable<Accounts>> = {},
): Promise<void> {
  await tdb.sql
    .insertInto('accounts')
    .values({
      id: randomUUID(),
      platform: 'instagram',
      account_id: accountId,
      send_state: 'active',
      sends_paused_until: null,
      pr_tokens: 20,
      pr_refilled_at: T0,
      send_tokens: 10,
      send_refilled_at: T0,
      rate_factor: 1,
      rate_until: null,
      paused_reason: null,
      ...overrides,
    })
    .execute();
}

async function read(accountId: string): Promise<AccountRecord> {
  const account = await inTx((tx) => getAccount(tx, accountId));
  if (account === null) throw new Error(`expected an accounts row for ${accountId}`);
  return account;
}

function take(accountId: string, bucket: 'pr' | 'send', now: Date) {
  return inTx((tx) =>
    takeToken(tx, { accountId, bucket, now, buckets: BUCKETS, inactiveRescheduleMs: INACTIVE_MS }),
  );
}

function starRow() {
  return tdb.sql
    .selectFrom('accounts')
    .selectAll()
    .where('account_id', '=', APP_ACCOUNT_ID)
    .executeTakeFirstOrThrow();
}

async function setStarPause(until: Date | null): Promise<void> {
  await tdb.sql
    .updateTable('accounts')
    .set({ sends_paused_until: until })
    .where('account_id', '=', APP_ACCOUNT_ID)
    .execute();
}

// beforeEach's reset() re-seeds the row for the next test.
async function deleteStarRow(): Promise<void> {
  await tdb.sql.deleteFrom('accounts').where('account_id', '=', APP_ACCOUNT_ID).execute();
}

function apply1996At(accountId: string, now: Date) {
  return inTx((tx) =>
    apply1996(tx, { accountId, now, pauseMs: PAUSE_MS, halfRateMs: HALF_RATE_MS }),
  );
}

function resumeAt(accountId: string, now: Date) {
  return inTx((tx) => resume(tx, { accountId, now, halfRateMs: HALF_RATE_MS }));
}

describe(`${ADR_0008_ROW_4}`, () => {
  it('first publish inserts an active row with full buckets and rate factor 1', async () => {
    const id = randomUUID();

    await inTx((tx) =>
      upsertAccountOnPublish(tx, { id, accountId: ACCT_A, now: T0, buckets: BUCKETS }),
    );

    expect(await read(ACCT_A)).toEqual({
      id,
      platform: 'instagram',
      accountId: ACCT_A,
      sendState: 'active',
      sendsPausedUntil: null,
      prTokens: 20,
      prRefilledAt: T0,
      sendTokens: 10,
      sendRefilledAt: T0,
      rateFactor: 1,
      rateUntil: null,
      pausedReason: null,
    });
  });

  it('a later publish keeps the pause state and buckets of the existing row', async () => {
    await seed(ACCT_A, {
      send_state: 'paused_abuse',
      sends_paused_until: at(HOUR_MS),
      pr_tokens: 3,
      send_tokens: 0,
      rate_factor: 0.5,
      rate_until: at(HALF_RATE_MS),
      paused_reason: 'abuse_1996',
    });
    const before = await read(ACCT_A);

    await inTx((tx) =>
      upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: ACCT_A,
        now: at(2 * HOUR_MS),
        buckets: BUCKETS,
      }),
    );

    expect(await read(ACCT_A)).toEqual(before);
    const rows = await tdb.sql
      .selectFrom('accounts')
      .selectAll()
      .where('account_id', '=', ACCT_A)
      .execute();
    expect(rows).toHaveLength(1);
  });
});

describe(`${ADR_0005_CONCURRENT}`, () => {
  it('pr bucket: 30 parallel takes at one now succeed exactly 20 times and leave it empty', async () => {
    await seed(ACCT_A);

    // Each take is its own transaction; the pool's 10 connections make them contend on the row.
    const results = await Promise.all(Array.from({ length: 30 }, () => take(ACCT_A, 'pr', T0)));

    expect(results.filter((r) => r.ok)).toHaveLength(20);
    expect(results.filter((r) => !r.ok)).toEqual(
      Array.from({ length: 10 }, () => ({
        ok: false,
        reason: 'no_token',
        retryAt: at(PR_REFILL_MS),
      })),
    );
    const after = await read(ACCT_A);
    expect(after.prTokens).toBe(0);
    expect(after.sendTokens).toBe(10);
  });

  it('send bucket: 25 parallel takes at one now succeed exactly 10 times and leave it empty', async () => {
    await seed(ACCT_A);

    const results = await Promise.all(Array.from({ length: 25 }, () => take(ACCT_A, 'send', T0)));

    expect(results.filter((r) => r.ok)).toHaveLength(10);
    expect(results.filter((r) => !r.ok)).toEqual(
      Array.from({ length: 15 }, () => ({
        ok: false,
        reason: 'no_token',
        retryAt: at(SEND_REFILL_MS),
      })),
    );
    const after = await read(ACCT_A);
    expect(after.sendTokens).toBe(0);
    expect(after.prTokens).toBe(20);
  });
});

describe(`${ADR_0005_LAGGING}`, () => {
  it('a now earlier than send_refilled_at takes one token without moving the refill time back', async () => {
    await seed(ACCT_A, { send_tokens: 5, send_refilled_at: at(10 * SECOND_MS) });

    expect(await take(ACCT_A, 'send', T0)).toEqual({ ok: true });
    const afterLagging = await read(ACCT_A);
    expect(afterLagging.sendTokens).toBe(4);
    expect(afterLagging.sendRefilledAt).toEqual(at(10 * SECOND_MS));

    // Had the lagging take moved send_refilled_at back to T0, this take would credit 10 s again.
    expect(await take(ACCT_A, 'send', at(10 * SECOND_MS))).toEqual({ ok: true });
    const afterCorrect = await read(ACCT_A);
    expect(afterCorrect.sendTokens).toBe(3);
    expect(afterCorrect.sendRefilledAt).toEqual(at(10 * SECOND_MS));
  });

  it('a lagging take on a nearly empty bucket fails and removes nothing', async () => {
    await seed(ACCT_A, { send_tokens: 0.5, send_refilled_at: at(10 * SECOND_MS) });

    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(10 * SECOND_MS + 250),
    });
    const after = await read(ACCT_A);
    expect(after.sendTokens).toBe(0.5);
    expect(after.sendRefilledAt).toEqual(at(10 * SECOND_MS));
  });

  it('accounts for the future refill time and rate transition when the clock lags', async () => {
    await seed(ACCT_A, {
      send_tokens: 0.5,
      send_refilled_at: at(10 * SECOND_MS),
      rate_factor: 0.5,
      rate_until: at(10 * SECOND_MS + 200),
    });
    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(10 * SECOND_MS + 350),
    });
    expect(await take(ACCT_A, 'send', at(10 * SECOND_MS + 350))).toEqual({ ok: true });
  });
});

describe(`${ADR_0005_REFILL}`, () => {
  it('the send bucket refills 2 per second and caps at capacity', async () => {
    await seed(ACCT_A, { send_tokens: 0 });
    await seed(ACCT_B, { send_tokens: 9 });

    expect(await take(ACCT_A, 'send', at(2 * SECOND_MS))).toEqual({ ok: true });
    expect(await take(ACCT_B, 'send', at(60 * SECOND_MS))).toEqual({ ok: true });

    const a = await read(ACCT_A);
    expect(a.sendTokens).toBe(3);
    expect(a.sendRefilledAt).toEqual(at(2 * SECOND_MS));
    // least(10, 9 + 60 * 2) - 1
    expect((await read(ACCT_B)).sendTokens).toBe(9);
  });

  it('the pr bucket refills 700 per hour and a take at retryAt succeeds', async () => {
    await seed(ACCT_A, { pr_tokens: 0 });

    expect(await take(ACCT_A, 'pr', T0)).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(PR_REFILL_MS),
    });
    expect(await take(ACCT_A, 'pr', at(PR_REFILL_MS - 1))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(PR_REFILL_MS),
    });
    expect(await take(ACCT_A, 'pr', at(PR_REFILL_MS))).toEqual({ ok: true });

    const after = await read(ACCT_A);
    expect(after.prTokens).toBeCloseTo(0.0000277778, 6);
    expect(after.prRefilledAt).toEqual(at(PR_REFILL_MS));
  });

  it('half rate applies while rate_until is after now', async () => {
    await seed(ACCT_A, {
      send_tokens: 0,
      pr_tokens: 0,
      pr_refilled_at: at(SECOND_MS),
      rate_factor: 0.5,
      rate_until: at(HOUR_MS),
    });

    // 1 s at 2/s halved refills exactly one token.
    expect(await take(ACCT_A, 'send', at(SECOND_MS))).toEqual({ ok: true });
    expect((await read(ACCT_A)).sendTokens).toBe(0);
    expect(await take(ACCT_A, 'send', at(SECOND_MS))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(SECOND_MS + SEND_HALF_RATE_REFILL_MS),
    });
    expect(await take(ACCT_A, 'pr', at(SECOND_MS))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(SECOND_MS + PR_HALF_RATE_REFILL_MS),
    });
  });

  it('credits half rate through rate_until', async () => {
    await seed(ACCT_A, { send_tokens: 0, rate_factor: 0.5, rate_until: at(SECOND_MS) });

    expect(await take(ACCT_A, 'send', at(SECOND_MS))).toEqual({ ok: true });
    expect((await read(ACCT_A)).sendTokens).toBe(0);
  });

  it.each([
    { bucket: 'send' as const, retryMs: 875 },
    { bucket: 'pr' as const, retryMs: 1375 },
  ])('computes refill across rate_until for $bucket', async ({ bucket, retryMs }) => {
    await seed(ACCT_A, { send_tokens: 0, pr_tokens: 0, rate_factor: 0.5, rate_until: at(750) });
    const buckets = { ...BUCKETS, prRefillPerHour: 3600 };
    const attempt = (now: Date) =>
      inTx((tx) =>
        takeToken(tx, {
          accountId: ACCT_A,
          bucket,
          now,
          buckets,
          inactiveRescheduleMs: INACTIVE_MS,
        }),
      );
    expect(await attempt(at(500))).toEqual({ ok: false, reason: 'no_token', retryAt: at(retryMs) });
    expect(await attempt(at(retryMs - 1))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(retryMs),
    });
    expect(await attempt(at(retryMs))).toEqual({ ok: true });
  });
});

describe(`${ADR_0005_NO_ROW}`, () => {
  it('an empty bucket of an active account reschedules to the next refill', async () => {
    await seed(ACCT_A, { send_tokens: 0 });
    const before = await read(ACCT_A);

    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(SEND_REFILL_MS),
    });
    expect(await read(ACCT_A)).toEqual(before);
  });

  it('an account pause reschedules to its end and lapses at it', async () => {
    await seed(ACCT_A, { sends_paused_until: at(10 * MINUTE_MS) });

    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'paused',
      retryAt: at(10 * MINUTE_MS),
    });
    expect((await read(ACCT_A)).sendTokens).toBe(10);
    expect(await take(ACCT_A, 'send', at(10 * MINUTE_MS))).toEqual({ ok: true });
  });

  it("a paused retryAt is the later of the account pause and the active '*' pause", async () => {
    await seed(ACCT_A, { sends_paused_until: at(10 * MINUTE_MS) });

    await setStarPause(at(20 * MINUTE_MS));
    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'paused',
      retryAt: at(20 * MINUTE_MS),
    });

    await setStarPause(at(5 * MINUTE_MS));
    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'paused',
      retryAt: at(10 * MINUTE_MS),
    });

    await setStarPause(at(-MINUTE_MS));
    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'paused',
      retryAt: at(10 * MINUTE_MS),
    });
  });

  it('a 1996 pause outranks its emptied buckets and reschedules to the pause end', async () => {
    await seed(ACCT_A);
    await apply1996At(ACCT_A, T0);

    expect(await take(ACCT_A, 'send', at(MINUTE_MS))).toEqual({
      ok: false,
      reason: 'paused',
      retryAt: at(PAUSE_MS),
    });
  });

  it("an active '*' pause outranks an empty bucket", async () => {
    await seed(ACCT_A, { send_tokens: 0 });
    await setStarPause(at(10 * MINUTE_MS));

    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'paused',
      retryAt: at(10 * MINUTE_MS),
    });
  });

  it.each(GATED_STATES)(
    'every non-active state reschedules by inactiveRescheduleMs, even with a pause set (%s)',
    async (state) => {
      const accountId = `acct-${state}`;
      await seed(accountId, { send_state: state, sends_paused_until: at(HOUR_MS) });
      const before = await read(accountId);

      const inactive = { ok: false, reason: 'inactive', retryAt: at(INACTIVE_MS) };
      expect(await take(accountId, 'send', T0)).toEqual(inactive);
      expect(await take(accountId, 'pr', T0)).toEqual(inactive);
      expect(await read(accountId)).toEqual(before);
    },
  );
});

describe(`${ADR_0005_NO_ACCOUNT}`, () => {
  it('a take for an account with no row answers no_account with a null retryAt', async () => {
    expect(await take(ACCT_MISSING, 'send', T0)).toEqual({
      ok: false,
      reason: 'no_account',
      retryAt: null,
    });
  });
});

describe(`${ADR_0005_APP_PAUSE}`, () => {
  it("the seeded '*' row reads as not paused on a fresh database", async () => {
    expect(await inTx((tx) => isAppPaused(tx, T0))).toBe(false);
  });

  it("an active '*' pause blocks every account until it lapses", async () => {
    await seed(ACCT_A);
    await seed(ACCT_B);

    await inTx((tx) => pauseAppUntil(tx, { until: at(MINUTE_MS) }));

    const paused = { ok: false, reason: 'paused', retryAt: at(MINUTE_MS) };
    expect(await take(ACCT_A, 'pr', T0)).toEqual(paused);
    expect(await take(ACCT_B, 'send', T0)).toEqual(paused);
    expect(await inTx((tx) => isAppPaused(tx, T0))).toBe(true);
    expect(await inTx((tx) => isAppPaused(tx, at(MINUTE_MS)))).toBe(false);
    expect(await take(ACCT_A, 'pr', at(MINUTE_MS))).toEqual({ ok: true });
  });

  it("pauseAppUntil throws when the '*' row is missing", async () => {
    await deleteStarRow();

    const rejected = inTx((tx) => pauseAppUntil(tx, { until: at(MINUTE_MS) }));

    await expect(rejected).rejects.toBeInstanceOf(Error);
    await expect(rejected).rejects.toThrow(
      "pauseAppUntil: the app-wide '*' accounts row is missing",
    );
  });

  it("isAppPaused throws instead of answering not paused when the '*' row is missing", async () => {
    await deleteStarRow();

    await expect(inTx((tx) => isAppPaused(tx, T0))).rejects.toBeInstanceOf(Error);
  });

  it("does not take a token when the '*' row is missing", async () => {
    await seed(ACCT_A);
    await deleteStarRow();

    await expect(take(ACCT_A, 'send', T0)).rejects.toThrow(
      "takeToken: the app-wide '*' accounts row is missing",
    );
    expect((await read(ACCT_A)).sendTokens).toBe(10);
  });
});

describe(`${ADR_0005_STAR_ROW}`, () => {
  it("pauseAppUntil writes only sends_paused_until on the '*' row and keeps the later end", async () => {
    const before = await starRow();

    await inTx((tx) => pauseAppUntil(tx, { until: at(10 * MINUTE_MS) }));
    await inTx((tx) => pauseAppUntil(tx, { until: at(5 * MINUTE_MS) }));

    expect(await starRow()).toEqual({ ...before, sends_paused_until: at(10 * MINUTE_MS) });
  });

  it("listActiveAccountIds lists active accounts only, never '*'", async () => {
    expect(await inTx((tx) => listActiveAccountIds(tx))).toEqual([]);

    await seed(ACCT_C);
    await seed(ACCT_B, { send_state: 'paused_abuse' });
    await seed(ACCT_A);

    expect(await inTx((tx) => listActiveAccountIds(tx))).toEqual([ACCT_A, ACCT_C]);
  });

  it("per-account reads and resume reject '*' and leave its row untouched", async () => {
    const before = await starRow();

    await expect(inTx((tx) => getAccount(tx, APP_ACCOUNT_ID))).rejects.toBeInstanceOf(RangeError);
    await expect(inTx((tx) => getSendState(tx, APP_ACCOUNT_ID))).rejects.toBeInstanceOf(RangeError);
    await expect(resumeAt(APP_ACCOUNT_ID, T0)).rejects.toBeInstanceOf(RangeError);

    expect(await starRow()).toEqual(before);
  });
});

describe(`${ADR_0005_RATE_LIMITED}`, () => {
  it('pauseAccountUntil keeps the later end and records the reason of the pause in force', async () => {
    await seed(ACCT_A);
    const pause = (until: Date, reason: string) =>
      inTx((tx) => pauseAccountUntil(tx, { accountId: ACCT_A, until, reason }));
    const untouched = {
      prTokens: 20,
      prRefilledAt: T0,
      sendTokens: 10,
      sendRefilledAt: T0,
    };

    await pause(at(10 * MINUTE_MS), 'rate_limited');
    expect(await read(ACCT_A)).toMatchObject({
      ...untouched,
      sendsPausedUntil: at(10 * MINUTE_MS),
      pausedReason: 'rate_limited',
    });

    await pause(at(5 * MINUTE_MS), 'usage_90');
    expect(await read(ACCT_A)).toMatchObject({
      ...untouched,
      sendsPausedUntil: at(10 * MINUTE_MS),
      pausedReason: 'rate_limited',
    });

    await pause(at(20 * MINUTE_MS), 'usage_90');
    expect(await read(ACCT_A)).toMatchObject({
      ...untouched,
      sendsPausedUntil: at(20 * MINUTE_MS),
      pausedReason: 'usage_90',
    });
  });

  it('a rate-limit pause inside the 1996 window keeps abuse_1996 so a second 1996 still escalates', async () => {
    await seed(ACCT_A);
    await apply1996At(ACCT_A, T0);

    await inTx((tx) =>
      pauseAccountUntil(tx, { accountId: ACCT_A, until: at(HOUR_MS), reason: 'rate_limited' }),
    );

    expect(await read(ACCT_A)).toMatchObject({
      sendsPausedUntil: at(HOUR_MS),
      pausedReason: 'abuse_1996',
      prTokens: 0,
      sendTokens: 0,
      prRefilledAt: at(HOUR_MS),
      sendRefilledAt: at(HOUR_MS),
    });
    // Without the moved zero start, 45 min of refill would let both buckets burst at the lapse.
    expect(await take(ACCT_A, 'send', at(HOUR_MS))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(HOUR_MS + SEND_HALF_RATE_REFILL_MS),
    });
    expect(await take(ACCT_A, 'pr', at(HOUR_MS))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(HOUR_MS + PR_HALF_RATE_REFILL_MS),
    });
    expect(await apply1996At(ACCT_A, at(2 * HOUR_MS))).toBe('escalated');
  });

  it('a pause no longer than the 1996 pause moves neither bucket away from the 1996 end', async () => {
    await seed(ACCT_A);
    await apply1996At(ACCT_A, T0);
    const pause = (until: Date) =>
      inTx((tx) => pauseAccountUntil(tx, { accountId: ACCT_A, until, reason: 'rate_limited' }));

    await pause(at(PAUSE_MS));
    await pause(at(10 * MINUTE_MS));

    expect(await read(ACCT_A)).toMatchObject({
      sendsPausedUntil: at(PAUSE_MS),
      prTokens: 0,
      sendTokens: 0,
      prRefilledAt: at(PAUSE_MS),
      sendRefilledAt: at(PAUSE_MS),
    });
  });

  it('only a bucket still at its 1996 zero start moves to the longer pause end', async () => {
    // Send holds tokens, so only pr carries the zero-start marker.
    await seed(ACCT_A, {
      sends_paused_until: at(PAUSE_MS),
      rate_factor: 0.5,
      rate_until: at(PAUSE_MS + HALF_RATE_MS),
      paused_reason: 'abuse_1996',
      pr_tokens: 0,
      pr_refilled_at: at(PAUSE_MS),
      send_tokens: 3,
      send_refilled_at: at(PAUSE_MS),
    });

    await inTx((tx) =>
      pauseAccountUntil(tx, { accountId: ACCT_A, until: at(HOUR_MS), reason: 'rate_limited' }),
    );

    expect(await read(ACCT_A)).toMatchObject({
      sendsPausedUntil: at(HOUR_MS),
      prTokens: 0,
      prRefilledAt: at(HOUR_MS),
      sendTokens: 3,
      sendRefilledAt: at(PAUSE_MS),
    });
  });

  it('a longer pause leaves a drained bucket that is not at a zero start where it is', async () => {
    // Takes drained both buckets at 5 min, so their refill time differs from the pause end.
    await seed(ACCT_A, {
      sends_paused_until: at(10 * MINUTE_MS),
      paused_reason: 'rate_limited',
      pr_tokens: 0,
      pr_refilled_at: at(5 * MINUTE_MS),
      send_tokens: 0,
      send_refilled_at: at(5 * MINUTE_MS),
    });

    await inTx((tx) =>
      pauseAccountUntil(tx, { accountId: ACCT_A, until: at(HOUR_MS), reason: 'rate_limited' }),
    );

    expect(await read(ACCT_A)).toMatchObject({
      sendsPausedUntil: at(HOUR_MS),
      prTokens: 0,
      prRefilledAt: at(5 * MINUTE_MS),
      sendTokens: 0,
      sendRefilledAt: at(5 * MINUTE_MS),
    });
  });

  it('a second longer pause moves both 1996 zero starts again', async () => {
    await seed(ACCT_A);
    await apply1996At(ACCT_A, T0);
    const pause = (until: Date) =>
      inTx((tx) => pauseAccountUntil(tx, { accountId: ACCT_A, until, reason: 'rate_limited' }));

    await pause(at(HOUR_MS));
    await pause(at(2 * HOUR_MS));

    expect(await read(ACCT_A)).toMatchObject({
      sendsPausedUntil: at(2 * HOUR_MS),
      prTokens: 0,
      sendTokens: 0,
      prRefilledAt: at(2 * HOUR_MS),
      sendRefilledAt: at(2 * HOUR_MS),
    });
  });

  it("a rate-limit pause on a gated account keeps the gate's reason", async () => {
    await seed(ACCT_A, {
      send_state: 'paused_abuse',
      paused_reason: '613/2018338',
      sends_paused_until: null,
    });

    await inTx((tx) =>
      pauseAccountUntil(tx, {
        accountId: ACCT_A,
        until: at(10 * MINUTE_MS),
        reason: 'rate_limited',
      }),
    );

    expect(await read(ACCT_A)).toMatchObject({
      sendsPausedUntil: at(10 * MINUTE_MS),
      pausedReason: '613/2018338',
      sendState: 'paused_abuse',
    });
  });

  it('pauseAccountUntil on a missing account throws an Error naming it', async () => {
    const rejected = inTx((tx) =>
      pauseAccountUntil(tx, { accountId: ACCT_MISSING, until: at(MINUTE_MS), reason: 'x' }),
    );

    await expect(rejected).rejects.toBeInstanceOf(Error);
    await expect(rejected).rejects.toThrow(ACCT_MISSING);
  });
});

describe(`${ADR_0005_ALERTS}`, () => {
  it('markAbuse moves an active account to paused_abuse once', async () => {
    await seed(ACCT_A);

    expect(await inTx((tx) => markAbuse(tx, { accountId: ACCT_A, reason: '613/2018338' }))).toBe(
      true,
    );
    expect(await inTx((tx) => markAbuse(tx, { accountId: ACCT_A, reason: '368' }))).toBe(false);

    expect(await read(ACCT_A)).toMatchObject({
      sendState: 'paused_abuse',
      pausedReason: '613/2018338',
    });
  });

  it('markReauthRequired moves an active account to reauth_required once', async () => {
    await seed(ACCT_A);

    expect(await inTx((tx) => markReauthRequired(tx, { accountId: ACCT_A, reason: '190' }))).toBe(
      true,
    );
    expect(await inTx((tx) => markReauthRequired(tx, { accountId: ACCT_A, reason: '190' }))).toBe(
      false,
    );

    expect(await read(ACCT_A)).toMatchObject({
      sendState: 'reauth_required',
      pausedReason: '190',
    });
  });

  it('a gated, offboarded or missing account is not changed by either mark', async () => {
    const befores: AccountRecord[] = [];
    for (const state of GATED_STATES) {
      await seed(`acct-${state}`, { send_state: state, paused_reason: 'orig' });
      befores.push(await read(`acct-${state}`));
    }

    for (const accountId of [...GATED_STATES.map((s) => `acct-${s}`), ACCT_MISSING]) {
      expect(await inTx((tx) => markAbuse(tx, { accountId, reason: '368' }))).toBe(false);
      expect(await inTx((tx) => markReauthRequired(tx, { accountId, reason: '190' }))).toBe(false);
    }

    for (const before of befores) {
      expect(await read(before.accountId)).toEqual(before);
    }
  });
});

describe(`${ADR_0005_1996}`, () => {
  it('the first 1996 pauses for pauseMs, empties both buckets until the pause end and halves the rate', async () => {
    await seed(ACCT_A);
    const before = await read(ACCT_A);

    expect(await apply1996At(ACCT_A, T0)).toBe('paused');

    expect(await read(ACCT_A)).toEqual({
      ...before,
      sendState: 'active',
      sendsPausedUntil: at(PAUSE_MS),
      prTokens: 0,
      sendTokens: 0,
      prRefilledAt: at(PAUSE_MS),
      sendRefilledAt: at(PAUSE_MS),
      rateFactor: 0.5,
      rateUntil: at(PAUSE_MS + HALF_RATE_MS),
      pausedReason: 'abuse_1996',
    });
    expect(await take(ACCT_A, 'send', at(PAUSE_MS))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(PAUSE_MS + SEND_HALF_RATE_REFILL_MS),
    });
    expect(await take(ACCT_A, 'send', at(PAUSE_MS + SECOND_MS))).toEqual({ ok: true });
  });

  it('a second 1996 within the window escalates to paused_abuse', async () => {
    await seed(ACCT_A);

    expect(await apply1996At(ACCT_A, T0)).toBe('paused');
    expect(await apply1996At(ACCT_A, at(HOUR_MS))).toBe('escalated');

    expect(await read(ACCT_A)).toMatchObject({
      sendState: 'paused_abuse',
      pausedReason: 'abuse_1996',
      sendsPausedUntil: at(PAUSE_MS),
    });
    expect(await take(ACCT_A, 'send', at(2 * HOUR_MS))).toEqual({
      ok: false,
      reason: 'inactive',
      retryAt: at(2 * HOUR_MS + INACTIVE_MS),
    });
  });

  it('a 1996 after rate_until pauses again', async () => {
    await seed(ACCT_A);

    expect(await apply1996At(ACCT_A, T0)).toBe('paused');
    // rate_until equal to now is no longer inside the window.
    expect(await apply1996At(ACCT_A, at(PAUSE_MS + HALF_RATE_MS))).toBe('paused');

    expect(await read(ACCT_A)).toMatchObject({
      sendState: 'active',
      sendsPausedUntil: at(2 * PAUSE_MS + HALF_RATE_MS),
      rateUntil: at(2 * PAUSE_MS + 2 * HALF_RATE_MS),
      rateFactor: 0.5,
    });
  });

  it("a 1996 during a resume's half-rate period is a first 1996", async () => {
    await seed(ACCT_A, { send_state: 'paused_abuse' });
    await resumeAt(ACCT_A, at(0));

    // Resume cleared paused_reason, so its rate_until alone does not count as a 1996 window.
    expect(await apply1996At(ACCT_A, at(HOUR_MS))).toBe('paused');
    expect(await read(ACCT_A)).toMatchObject({
      sendState: 'active',
      sendsPausedUntil: at(HOUR_MS + PAUSE_MS),
      pausedReason: 'abuse_1996',
    });
  });

  it('a first 1996 keeps a longer existing pause', async () => {
    await seed(ACCT_A, { sends_paused_until: at(HOUR_MS), paused_reason: 'rate_limited' });

    expect(await apply1996At(ACCT_A, T0)).toBe('paused');

    expect(await read(ACCT_A)).toMatchObject({
      sendsPausedUntil: at(HOUR_MS),
      prTokens: 0,
      sendTokens: 0,
      prRefilledAt: at(HOUR_MS),
      sendRefilledAt: at(HOUR_MS),
      rateFactor: 0.5,
      rateUntil: at(HOUR_MS + HALF_RATE_MS),
      pausedReason: 'abuse_1996',
    });
  });

  it('a 1996 on a non-active account changes nothing', async () => {
    await seed(ACCT_A, { send_state: 'paused_abuse', paused_reason: 'orig' });
    const before = await read(ACCT_A);

    expect(await apply1996At(ACCT_A, T0)).toBe('paused');

    expect(await read(ACCT_A)).toEqual(before);
  });

  it('a 1996 for an account with no row throws an Error naming it', async () => {
    const rejected = apply1996At(ACCT_MISSING, T0);

    await expect(rejected).rejects.toBeInstanceOf(Error);
    await expect(rejected).rejects.toThrow(ACCT_MISSING);
  });
});

describe(`${ADR_0005_RESUME}`, () => {
  it.each(GATED_STATES)('resume from %s zeroes both buckets and halves the rate', async (state) => {
    const accountId = `acct-${state}`;
    await seed(accountId, {
      send_state: state,
      sends_paused_until: at(HOUR_MS),
      pr_tokens: 7,
      send_tokens: 3,
      paused_reason: 'orig',
    });
    const before = await read(accountId);
    const expected = {
      ...before,
      sendState: 'active',
      sendsPausedUntil: null,
      prTokens: 0,
      sendTokens: 0,
      prRefilledAt: at(10 * MINUTE_MS),
      sendRefilledAt: at(10 * MINUTE_MS),
      rateFactor: 0.5,
      rateUntil: at(10 * MINUTE_MS + HALF_RATE_MS),
      pausedReason: null,
    };

    expect(await resumeAt(accountId, at(10 * MINUTE_MS))).toEqual(expected);
    expect(await read(accountId)).toEqual(expected);
  });

  it('after resume both buckets drain at half rate', async () => {
    await seed(ACCT_A, { send_state: 'paused_abuse' });
    await resumeAt(ACCT_A, at(10 * MINUTE_MS));

    expect(await take(ACCT_A, 'send', at(10 * MINUTE_MS))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(10 * MINUTE_MS + SEND_HALF_RATE_REFILL_MS),
    });
    expect(await take(ACCT_A, 'pr', at(10 * MINUTE_MS))).toEqual({
      ok: false,
      reason: 'no_token',
      retryAt: at(10 * MINUTE_MS + PR_HALF_RATE_REFILL_MS),
    });
    expect(await take(ACCT_A, 'send', at(10 * MINUTE_MS + SECOND_MS))).toEqual({ ok: true });
  });

  it('resume of a missing account returns null', async () => {
    expect(await resumeAt(ACCT_MISSING, T0)).toBeNull();
  });
});

describe(`${ADR_0005_OFFBOARD}`, () => {
  it('offboard sets only send_state, then the account is inactive, unlisted, and resumable', async () => {
    await seed(ACCT_A, {
      pr_tokens: 7,
      send_tokens: 3,
      sends_paused_until: at(HOUR_MS),
      paused_reason: 'orig',
    });
    const before = await read(ACCT_A);

    expect(await inTx((tx) => offboard(tx, { accountId: ACCT_A }))).toEqual({
      ...before,
      sendState: 'offboarded',
    });
    expect(await inTx((tx) => getSendState(tx, ACCT_A))).toBe('offboarded');
    expect(await take(ACCT_A, 'send', T0)).toEqual({
      ok: false,
      reason: 'inactive',
      retryAt: at(INACTIVE_MS),
    });
    expect(await inTx((tx) => listActiveAccountIds(tx))).toEqual([]);
    expect((await resumeAt(ACCT_A, at(MINUTE_MS)))?.sendState).toBe('active');
  });

  it('offboard of a missing account returns null and getSendState answers null', async () => {
    expect(await inTx((tx) => offboard(tx, { accountId: ACCT_MISSING }))).toBeNull();
    expect(await inTx((tx) => getSendState(tx, ACCT_MISSING))).toBeNull();
    expect(await inTx((tx) => getAccount(tx, ACCT_MISSING))).toBeNull();
  });
});

describe('public boundary validation', () => {
  const VALID_TAKE = {
    accountId: ACCT_A,
    bucket: 'send',
    now: T0,
    buckets: BUCKETS,
    inactiveRescheduleMs: INACTIVE_MS,
  } as const;

  it.each([
    { name: "accountId '*'", params: { ...VALID_TAKE, accountId: APP_ACCOUNT_ID } },
    { name: "accountId ''", params: { ...VALID_TAKE, accountId: '' } },
    { name: 'an invalid now', params: { ...VALID_TAKE, now: new Date('invalid') } },
    { name: 'prCapacity 0', params: { ...VALID_TAKE, buckets: { ...BUCKETS, prCapacity: 0 } } },
    {
      name: 'sendRefillPerSecond NaN',
      params: { ...VALID_TAKE, buckets: { ...BUCKETS, sendRefillPerSecond: Number.NaN } },
    },
    {
      name: 'prRefillPerHour Infinity',
      params: {
        ...VALID_TAKE,
        buckets: { ...BUCKETS, prRefillPerHour: Number.POSITIVE_INFINITY },
      },
    },
    {
      name: 'sendCapacity -1',
      params: { ...VALID_TAKE, buckets: { ...BUCKETS, sendCapacity: -1 } },
    },
    { name: 'inactiveRescheduleMs -1', params: { ...VALID_TAKE, inactiveRescheduleMs: -1 } },
    { name: 'inactiveRescheduleMs 1.5', params: { ...VALID_TAKE, inactiveRescheduleMs: 1.5 } },
    // The cast mimics an untyped caller; the bucket picks SQL columns, so it must be checked.
    { name: "bucket 'bogus'", params: { ...VALID_TAKE, bucket: 'bogus' as 'pr' } },
  ])('takeToken rejects $name with RangeError', async ({ params }) => {
    // A valid row exists, so only validation can make the take reject.
    await seed(ACCT_A);

    const rejected = inTx((tx) => takeToken(tx, params));

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow('takeToken');
  });

  it.each<{ name: string; call: (tx: Tx) => Promise<unknown> }>([
    {
      name: 'upsertAccountOnPublish',
      call: (tx) =>
        upsertAccountOnPublish(tx, {
          id: randomUUID(),
          accountId: APP_ACCOUNT_ID,
          now: T0,
          buckets: BUCKETS,
        }),
    },
    { name: 'getAccount', call: (tx) => getAccount(tx, APP_ACCOUNT_ID) },
    { name: 'getSendState', call: (tx) => getSendState(tx, APP_ACCOUNT_ID) },
    {
      name: 'pauseAccountUntil',
      call: (tx) =>
        pauseAccountUntil(tx, { accountId: APP_ACCOUNT_ID, until: at(MINUTE_MS), reason: 'x' }),
    },
    { name: 'markAbuse', call: (tx) => markAbuse(tx, { accountId: APP_ACCOUNT_ID, reason: 'x' }) },
    {
      name: 'markReauthRequired',
      call: (tx) => markReauthRequired(tx, { accountId: APP_ACCOUNT_ID, reason: 'x' }),
    },
    {
      name: 'apply1996',
      call: (tx) =>
        apply1996(tx, {
          accountId: APP_ACCOUNT_ID,
          now: T0,
          pauseMs: PAUSE_MS,
          halfRateMs: HALF_RATE_MS,
        }),
    },
    {
      name: 'resume',
      call: (tx) => resume(tx, { accountId: APP_ACCOUNT_ID, now: T0, halfRateMs: HALF_RATE_MS }),
    },
    { name: 'offboard', call: (tx) => offboard(tx, { accountId: APP_ACCOUNT_ID }) },
  ])("$name rejects '*' with RangeError and leaves its row untouched", async ({ name, call }) => {
    const before = await starRow();

    const rejected = inTx(call);

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow(name);
    expect(await starRow()).toEqual(before);
  });

  it.each<{ name: string; fn: string; call: (tx: Tx) => Promise<unknown> }>([
    {
      name: 'apply1996 pauseMs -1',
      fn: 'apply1996',
      call: (tx) =>
        apply1996(tx, { accountId: ACCT_A, now: T0, pauseMs: -1, halfRateMs: HALF_RATE_MS }),
    },
    {
      name: 'apply1996 halfRateMs 1.5',
      fn: 'apply1996',
      call: (tx) =>
        apply1996(tx, { accountId: ACCT_A, now: T0, pauseMs: PAUSE_MS, halfRateMs: 1.5 }),
    },
    {
      name: 'resume halfRateMs NaN',
      fn: 'resume',
      call: (tx) => resume(tx, { accountId: ACCT_A, now: T0, halfRateMs: Number.NaN }),
    },
    {
      name: 'pauseAccountUntil an invalid until',
      fn: 'pauseAccountUntil',
      call: (tx) => pauseAccountUntil(tx, { accountId: ACCT_A, until: new Date('x'), reason: 'x' }),
    },
    {
      name: 'pauseAppUntil an invalid until',
      fn: 'pauseAppUntil',
      call: (tx) => pauseAppUntil(tx, { until: new Date('x') }),
    },
    {
      name: 'isAppPaused an invalid now',
      fn: 'isAppPaused',
      call: (tx) => isAppPaused(tx, new Date('x')),
    },
    {
      name: 'upsertAccountOnPublish prCapacity -5',
      fn: 'upsertAccountOnPublish',
      call: (tx) =>
        upsertAccountOnPublish(tx, {
          id: randomUUID(),
          accountId: ACCT_B,
          now: T0,
          buckets: { ...BUCKETS, prCapacity: -5 },
        }),
    },
  ])('$name rejects with RangeError', async ({ fn, call }) => {
    // A valid row exists, so only validation can make the call reject.
    await seed(ACCT_A);

    const rejected = inTx(call);

    await expect(rejected).rejects.toBeInstanceOf(RangeError);
    await expect(rejected).rejects.toThrow(fn);
  });
});
