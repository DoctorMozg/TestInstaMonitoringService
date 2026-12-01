import { sql, type RawBuilder, type Selectable } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import { SEND_STATES, type Platform, type SendState } from './enums.ts';
import type { Accounts } from './types.ts';

export type AccountRecord = {
  id: string;
  platform: string;
  accountId: string;
  sendState: SendState;
  sendsPausedUntil: Date | null;
  prTokens: number;
  prRefilledAt: Date;
  sendTokens: number;
  sendRefilledAt: Date;
  rateFactor: number;
  rateUntil: Date | null;
  pausedReason: string | null;
};

export type BucketConfig = {
  prCapacity: number;
  prRefillPerHour: number;
  sendCapacity: number;
  sendRefillPerSecond: number;
};

type Bucket = 'pr' | 'send';
type TakeTokenResult =
  | { ok: true }
  | { ok: false; reason: 'no_account' | 'paused' | 'inactive' | 'no_token'; retryAt: Date | null };

const APP_ACCOUNT_ID = '*';
const ABUSE_1996 = 'abuse_1996';
const PLATFORM: Platform = 'instagram';

const BUCKET_COLUMNS = {
  pr: { tokens: 'pr_tokens', refilledAt: 'pr_refilled_at' },
  send: { tokens: 'send_tokens', refilledAt: 'send_refilled_at' },
} as const;

function assertAccountId(fn: string, accountId: string): void {
  if (accountId === '' || accountId === APP_ACCOUNT_ID) {
    throw new RangeError(
      `${fn}: accountId must be a non-empty account id other than '*': ${accountId}`,
    );
  }
}

function assertDate(fn: string, field: string, d: Date): void {
  if (!(d instanceof Date) || Number.isNaN(d.getTime())) {
    throw new RangeError(`${fn}: ${field} must be a valid Date: ${String(d)}`);
  }
}

function assertMs(fn: string, field: string, v: number): void {
  if (!Number.isSafeInteger(v) || v < 0) {
    throw new RangeError(`${fn}: ${field} must be a non-negative integer: ${String(v)}`);
  }
}

function assertBuckets(fn: string, b: BucketConfig): void {
  for (const field of [
    'prCapacity',
    'prRefillPerHour',
    'sendCapacity',
    'sendRefillPerSecond',
  ] as const) {
    const v = b[field];
    if (!Number.isFinite(v) || v <= 0) {
      throw new RangeError(
        `${fn}: buckets.${field} must be a positive finite number: ${String(v)}`,
      );
    }
  }
}

function isSendState(value: string): value is SendState {
  return (SEND_STATES as readonly string[]).includes(value);
}

function toSendState(value: string, rowId: string): SendState {
  if (!isSendState(value)) {
    throw new Error(`accounts.send_state has unknown value: ${value} (account ${rowId})`);
  }
  return value;
}

function toAccount(row: Selectable<Accounts>): AccountRecord {
  return {
    id: row.id,
    platform: row.platform,
    accountId: row.account_id,
    sendState: toSendState(row.send_state, row.id),
    sendsPausedUntil: row.sends_paused_until,
    prTokens: Number(row.pr_tokens),
    prRefilledAt: row.pr_refilled_at,
    sendTokens: Number(row.send_tokens),
    sendRefilledAt: row.send_refilled_at,
    rateFactor: Number(row.rate_factor),
    rateUntil: row.rate_until,
    pausedReason: row.paused_reason,
  };
}

// The same fragments feed the UPDATE and the retryAt read, so both use one numeric arithmetic.
function bucketTerms(
  bucket: Bucket,
  b: BucketConfig,
  now: Date,
): {
  tokens: RawBuilder<unknown>;
  refilledAt: RawBuilder<unknown>;
  level: RawBuilder<unknown>;
  refillMs: RawBuilder<unknown>;
} {
  const tokens = sql.ref(BUCKET_COLUMNS[bucket].tokens);
  const refilledAt = sql.ref(BUCKET_COLUMNS[bucket].refilledAt);
  const capacity = bucket === 'pr' ? b.prCapacity : b.sendCapacity;
  const perSecond =
    bucket === 'pr'
      ? sql`(${b.prRefillPerHour}::numeric / 3600)`
      : sql`${b.sendRefillPerSecond}::numeric`;
  const discountedSeconds = sql`CASE WHEN rate_until IS NULL THEN 0 ELSE
    greatest(extract(epoch from (least(${now}::timestamptz, rate_until) - ${refilledAt}))::numeric, 0) END`;
  const fullSeconds = sql`greatest(extract(epoch from (${now}::timestamptz - greatest(${refilledAt}, coalesce(rate_until, ${refilledAt}))))::numeric, 0)`;
  const level = sql`least(${capacity}::numeric, ${tokens} + ${perSecond} * (${discountedSeconds} * rate_factor + ${fullSeconds}))`;
  const deficit = sql`greatest(1 - ${level}, 0)`;
  const effectiveAt = sql`greatest(${now}::timestamptz, ${refilledAt})`;
  const lagSeconds = sql`greatest(extract(epoch from (${refilledAt} - ${now}::timestamptz))::numeric, 0)`;
  const remainingDiscounted = sql`greatest(extract(epoch from (coalesce(rate_until, ${effectiveAt}) - ${effectiveAt}))::numeric, 0)`;
  const discountedCredit = sql`(${remainingDiscounted} * ${perSecond} * rate_factor)`;
  const refillMs = sql`ceil(1000 * (${lagSeconds} + CASE
    WHEN ${deficit} = 0 THEN 0
    WHEN ${deficit} <= ${discountedCredit} THEN ${deficit} / (${perSecond} * rate_factor)
    ELSE ${remainingDiscounted} + (${deficit} - ${discountedCredit}) / ${perSecond}
  END))`;
  return { tokens, refilledAt, level, refillMs };
}

export async function upsertAccountOnPublish(
  tx: Tx,
  p: { id: string; accountId: string; now: Date; buckets: BucketConfig },
): Promise<void> {
  assertAccountId('upsertAccountOnPublish', p.accountId);
  assertDate('upsertAccountOnPublish', 'now', p.now);
  assertBuckets('upsertAccountOnPublish', p.buckets);
  await sqlOf(tx)
    .insertInto('accounts')
    .values({
      id: p.id,
      platform: PLATFORM,
      account_id: p.accountId,
      send_state: 'active',
      sends_paused_until: null,
      pr_tokens: p.buckets.prCapacity,
      pr_refilled_at: p.now,
      send_tokens: p.buckets.sendCapacity,
      send_refilled_at: p.now,
      rate_factor: 1,
      rate_until: null,
      paused_reason: null,
    })
    .onConflict((oc) => oc.columns(['platform', 'account_id']).doNothing())
    .execute();
}

export async function getAccount(tx: Tx, accountId: string): Promise<AccountRecord | null> {
  assertAccountId('getAccount', accountId);
  const row = await sqlOf(tx)
    .selectFrom('accounts')
    .selectAll()
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', accountId)
    .executeTakeFirst();
  return row === undefined ? null : toAccount(row);
}

export async function getSendState(tx: Tx, accountId: string): Promise<SendState | null> {
  assertAccountId('getSendState', accountId);
  const row = await sqlOf(tx)
    .selectFrom('accounts')
    .select(['id', 'send_state'])
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', accountId)
    .executeTakeFirst();
  return row === undefined ? null : toSendState(row.send_state, row.id);
}

export async function listActiveAccountIds(tx: Tx): Promise<string[]> {
  const rows = await sqlOf(tx)
    .selectFrom('accounts')
    .select('account_id')
    .where('platform', '=', PLATFORM)
    .where('send_state', '=', 'active')
    .where('account_id', '<>', APP_ACCOUNT_ID)
    .orderBy('account_id')
    .execute();
  return rows.map((r) => r.account_id);
}

export async function isAppPaused(tx: Tx, now: Date): Promise<boolean> {
  assertDate('isAppPaused', 'now', now);
  const row = await sqlOf(tx)
    .selectFrom('accounts')
    .select('sends_paused_until')
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', APP_ACCOUNT_ID)
    .executeTakeFirst();
  // A broken seed must fail loudly rather than read as "not paused".
  if (row === undefined) throw new Error("isAppPaused: the app-wide '*' accounts row is missing");
  const until = row.sends_paused_until;
  return until !== null && until.getTime() > now.getTime();
}

export async function takeToken(
  tx: Tx,
  p: {
    accountId: string;
    bucket: Bucket;
    now: Date;
    buckets: BucketConfig;
    inactiveRescheduleMs: number;
  },
): Promise<TakeTokenResult> {
  assertAccountId('takeToken', p.accountId);
  if (p.bucket !== 'pr' && p.bucket !== 'send') {
    throw new RangeError(`takeToken: bucket must be 'pr' or 'send': ${String(p.bucket)}`);
  }
  assertDate('takeToken', 'now', p.now);
  assertBuckets('takeToken', p.buckets);
  assertMs('takeToken', 'inactiveRescheduleMs', p.inactiveRescheduleMs);
  const db = sqlOf(tx);
  const { tokens, refilledAt, level, refillMs } = bucketTerms(p.bucket, p.buckets, p.now);

  // Settlement can lock an account before pausing the app, so use that order here too.
  const account = await db
    .selectFrom('accounts')
    .select('id')
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .forUpdate()
    .executeTakeFirst();
  if (account === undefined) return { ok: false, reason: 'no_account', retryAt: null };

  // Shared locks allow other takes but serialize each take against app-wide pause writes.
  const app = await db
    .selectFrom('accounts')
    .select('id')
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', APP_ACCOUNT_ID)
    .forShare()
    .executeTakeFirst();
  if (app === undefined) throw new Error("takeToken: the app-wide '*' accounts row is missing");

  // greatest() keeps a lagging clock from moving refilled_at back, which would credit the skew twice.
  const taken = await sql<{ id: string }>`
    UPDATE accounts
    SET ${tokens} = ${level} - 1,
        ${refilledAt} = greatest(${refilledAt}, ${p.now}::timestamptz)
    WHERE platform = ${PLATFORM} AND account_id = ${p.accountId}
      AND ${level} - 1 >= 0
      AND send_state = 'active'
      AND (sends_paused_until IS NULL OR sends_paused_until <= ${p.now}::timestamptz)
      AND NOT EXISTS (
        SELECT 1 FROM accounts AS app
        WHERE app.platform = ${PLATFORM} AND app.account_id = ${APP_ACCOUNT_ID}
          AND app.sends_paused_until > ${p.now}::timestamptz
      )
    RETURNING id
  `.execute(db);
  if (taken.rows.length > 0) return { ok: true };

  const { rows } = await sql<{
    send_state: string;
    sends_paused_until: Date | null;
    app_paused_until: Date | null;
    refill_ms: string;
  }>`
    SELECT send_state, sends_paused_until,
      (SELECT app.sends_paused_until FROM accounts AS app
        WHERE app.platform = ${PLATFORM} AND app.account_id = ${APP_ACCOUNT_ID})
        AS app_paused_until,
      ${refillMs} AS refill_ms
    FROM accounts
    WHERE platform = ${PLATFORM} AND account_id = ${p.accountId}
  `.execute(db);
  const row = rows[0];
  if (row === undefined) return { ok: false, reason: 'no_account', retryAt: null };

  const nowMs = p.now.getTime();
  if (row.send_state !== 'active') {
    return { ok: false, reason: 'inactive', retryAt: new Date(nowMs + p.inactiveRescheduleMs) };
  }
  const pauseEnds = [row.sends_paused_until, row.app_paused_until]
    .filter((d): d is Date => d !== null && d.getTime() > nowMs)
    .map((d) => d.getTime());
  if (pauseEnds.length > 0) {
    return { ok: false, reason: 'paused', retryAt: new Date(Math.max(...pauseEnds)) };
  }
  // A row that now looks takeable saw newer state than the UPDATE; the clamped deficit gives 0 ms.
  return { ok: false, reason: 'no_token', retryAt: new Date(nowMs + Number(row.refill_ms)) };
}

// SET reads the old row, so a bucket still at its 1996 zero start (empty, refilled at the old
// pause end) follows a longer pause end instead of refilling during the extension.
function zeroStartRefilledAt(bucket: Bucket, until: Date): RawBuilder<Date> {
  const tokens = sql.ref(BUCKET_COLUMNS[bucket].tokens);
  const refilledAt = sql.ref(BUCKET_COLUMNS[bucket].refilledAt);
  return sql<Date>`CASE
    WHEN ${tokens} = 0
      AND ${refilledAt} = sends_paused_until
      AND sends_paused_until < ${until}::timestamptz
    THEN ${until}::timestamptz
    ELSE ${refilledAt}
  END`;
}

export async function pauseAccountUntil(
  tx: Tx,
  p: { accountId: string; until: Date; reason: string },
): Promise<void> {
  assertAccountId('pauseAccountUntil', p.accountId);
  assertDate('pauseAccountUntil', 'until', p.until);
  // Overwriting abuse_1996 inside its window would stop a second 1996 from escalating,
  // and a gated account keeps the gate's reason so the operator sees why it stopped.
  const row = await sqlOf(tx)
    .updateTable('accounts')
    .set({
      sends_paused_until: sql<Date>`greatest(sends_paused_until, ${p.until}::timestamptz)`,
      paused_reason: sql<string | null>`CASE
        WHEN send_state = 'active'
          AND (sends_paused_until IS NULL OR sends_paused_until < ${p.until}::timestamptz)
          AND NOT coalesce(paused_reason = ${ABUSE_1996} AND rate_until > ${p.until}::timestamptz, false)
        THEN ${p.reason}::text
        ELSE paused_reason
      END`,
      pr_refilled_at: zeroStartRefilledAt('pr', p.until),
      send_refilled_at: zeroStartRefilledAt('send', p.until),
    })
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .returning('id')
    .executeTakeFirst();
  if (row === undefined) {
    throw new Error(`pauseAccountUntil: no accounts row for account ${p.accountId}`);
  }
}

export async function pauseAppUntil(tx: Tx, p: { until: Date }): Promise<void> {
  assertDate('pauseAppUntil', 'until', p.until);
  const row = await sqlOf(tx)
    .updateTable('accounts')
    .set({ sends_paused_until: sql<Date>`greatest(sends_paused_until, ${p.until}::timestamptz)` })
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', APP_ACCOUNT_ID)
    .returning('id')
    .executeTakeFirst();
  if (row === undefined) throw new Error("pauseAppUntil: the app-wide '*' accounts row is missing");
}

export async function markAbuse(
  tx: Tx,
  p: { accountId: string; reason: string },
): Promise<boolean> {
  assertAccountId('markAbuse', p.accountId);
  // Only entering a gate changes state, so the caller alerts once per gate.
  const row = await sqlOf(tx)
    .updateTable('accounts')
    .set({ send_state: 'paused_abuse', paused_reason: p.reason })
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .where('send_state', '=', 'active')
    .returning('id')
    .executeTakeFirst();
  return row !== undefined;
}

export async function markReauthRequired(
  tx: Tx,
  p: { accountId: string; reason: string },
): Promise<boolean> {
  assertAccountId('markReauthRequired', p.accountId);
  const row = await sqlOf(tx)
    .updateTable('accounts')
    .set({ send_state: 'reauth_required', paused_reason: p.reason })
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .where('send_state', '=', 'active')
    .returning('id')
    .executeTakeFirst();
  return row !== undefined;
}

export async function apply1996(
  tx: Tx,
  p: { accountId: string; now: Date; pauseMs: number; halfRateMs: number },
): Promise<'paused' | 'escalated'> {
  assertAccountId('apply1996', p.accountId);
  assertDate('apply1996', 'now', p.now);
  assertMs('apply1996', 'pauseMs', p.pauseMs);
  assertMs('apply1996', 'halfRateMs', p.halfRateMs);
  const db = sqlOf(tx);
  // The row lock serializes concurrent 1996 handlers for one account.
  const row = await db
    .selectFrom('accounts')
    .select(['send_state', 'sends_paused_until', 'paused_reason', 'rate_until'])
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .forUpdate()
    .executeTakeFirst();
  if (row === undefined) throw new Error(`apply1996: no accounts row for account ${p.accountId}`);
  if (row.send_state !== 'active') return 'paused';

  const nowMs = p.now.getTime();
  if (
    row.paused_reason === ABUSE_1996 &&
    row.rate_until !== null &&
    row.rate_until.getTime() > nowMs
  ) {
    await db
      .updateTable('accounts')
      .set({ send_state: 'paused_abuse' })
      .where('platform', '=', PLATFORM)
      .where('account_id', '=', p.accountId)
      .execute();
    return 'escalated';
  }

  // A longer existing pause (for example one Meta asked for) is kept, not shortened.
  const endMs = Math.max(
    row.sends_paused_until?.getTime() ?? Number.NEGATIVE_INFINITY,
    nowMs + p.pauseMs,
  );
  const end = new Date(endMs);
  await db
    .updateTable('accounts')
    .set({
      sends_paused_until: end,
      pr_tokens: 0,
      send_tokens: 0,
      pr_refilled_at: end,
      send_refilled_at: end,
      rate_factor: 0.5,
      rate_until: new Date(endMs + p.halfRateMs),
      paused_reason: ABUSE_1996,
    })
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .execute();
  return 'paused';
}

export async function resume(
  tx: Tx,
  p: { accountId: string; now: Date; halfRateMs: number },
): Promise<AccountRecord | null> {
  assertAccountId('resume', p.accountId);
  assertDate('resume', 'now', p.now);
  assertMs('resume', 'halfRateMs', p.halfRateMs);
  const row = await sqlOf(tx)
    .updateTable('accounts')
    .set({
      send_state: 'active',
      pr_tokens: 0,
      send_tokens: 0,
      pr_refilled_at: p.now,
      send_refilled_at: p.now,
      rate_factor: 0.5,
      rate_until: new Date(p.now.getTime() + p.halfRateMs),
      sends_paused_until: null,
      paused_reason: null,
    })
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toAccount(row);
}

export async function offboard(tx: Tx, p: { accountId: string }): Promise<AccountRecord | null> {
  assertAccountId('offboard', p.accountId);
  const row = await sqlOf(tx)
    .updateTable('accounts')
    .set({ send_state: 'offboarded' })
    .where('platform', '=', PLATFORM)
    .where('account_id', '=', p.accountId)
    .returningAll()
    .executeTakeFirst();
  return row === undefined ? null : toAccount(row);
}
