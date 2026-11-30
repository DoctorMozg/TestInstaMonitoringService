import { withTx, type Db, type Tx } from '#db/connection';
import { resolveAlias } from '#db/contacts';
import type { Platform } from '#db/enums';
import { lockUserKey, type UserKey } from '#db/locks';
import { getWait, type WaitRecord } from '#db/waits';

// The key read before the lock was stale (ADR-0002), so the whole transaction must run again.
export class RestartTransaction extends Error {
  override readonly name = 'RestartTransaction';
}

function assertNonEmpty(fn: string, field: string, value: string): void {
  if (typeof value !== 'string' || value === '') {
    throw new RangeError(`${fn}: ${field} must be a non-empty string: ${JSON.stringify(value)}`);
  }
}

// fn may run up to maxTries times: give each attempt a fresh PostCommit (or discard it before
// retrying), because callbacks queued by a rolled-back attempt must not flush.
export async function withRestart<T>(db: Db, fn: (tx: Tx) => Promise<T>, maxTries = 3): Promise<T> {
  if (!Number.isSafeInteger(maxTries) || maxTries < 1) {
    throw new RangeError(`withRestart: maxTries must be a positive integer: ${String(maxTries)}`);
  }
  for (let attempt = 1; ; attempt++) {
    try {
      // Attempts must run one after another: each retry needs the previous transaction rolled back.
      // oxlint-disable-next-line no-await-in-loop
      return await withTx(db, fn);
    } catch (err) {
      if (!(err instanceof RestartTransaction) || attempt >= maxTries) throw err;
    }
  }
}

export async function lockAuthorKey(
  tx: Tx,
  p: { platform: Platform; accountId: string; fromId: string },
): Promise<UserKey> {
  assertNonEmpty('lockAuthorKey', 'accountId', p.accountId);
  assertNonEmpty('lockAuthorKey', 'fromId', p.fromId);
  const lookup = { platform: p.platform, accountId: p.accountId, commentAuthorId: p.fromId };
  const igsid = (await resolveAlias(tx, lookup)) ?? p.fromId;
  const key: UserKey = { platform: p.platform, accountId: p.accountId, igsid };
  await lockUserKey(tx, key);
  // An alias committed while we waited on the lock means we hold the wrong key's lock.
  const reread = (await resolveAlias(tx, lookup)) ?? p.fromId;
  if (reread !== igsid) {
    throw new RestartTransaction(
      `lockAuthorKey: alias of ${p.fromId} changed from ${igsid} to ${reread} while locking`,
    );
  }
  return key;
}

export async function lockWaitKey(tx: Tx, waitId: string): Promise<WaitRecord | null> {
  assertNonEmpty('lockWaitKey', 'waitId', waitId);
  const wait = await getWait(tx, waitId);
  if (wait === null) return null;
  await lockUserKey(tx, {
    platform: wait.platform,
    accountId: wait.accountId,
    igsid: wait.contactIgsid,
  });
  // A rebind may have re-keyed the wait while we waited on the old key's lock.
  const reread = await getWait(tx, waitId);
  if (reread === null) throw new Error(`lockWaitKey: wait ${waitId} disappeared while locking`);
  if (reread.contactIgsid !== wait.contactIgsid) {
    throw new RestartTransaction(
      `lockWaitKey: wait ${waitId} was re-keyed from ${wait.contactIgsid} to ${reread.contactIgsid} while locking`,
    );
  }
  return reread;
}

// Inbound DMs carry the IGSID itself (sender.id), so there is no alias to re-read.
export async function lockSenderKey(tx: Tx, key: UserKey): Promise<void> {
  assertNonEmpty('lockSenderKey', 'accountId', key.accountId);
  assertNonEmpty('lockSenderKey', 'igsid', key.igsid);
  await lockUserKey(tx, key);
}
