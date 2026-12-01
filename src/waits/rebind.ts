import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import type { Tx } from '#db/connection';
import { insertAlias } from '#db/contacts';
import { lockUserKey, type UserKey } from '#db/locks';
import { rekeyRunsContact, type RunRecord } from '#db/runs';
import { findOpenWait, getWait, rekeyWaits, type WaitRecord } from '#db/waits';
import { enqueue } from '#jobs/enqueue';
import { rerouteKey } from '#jobs/kinds';
import { metrics } from '#shared/metrics';
import type { PostCommit } from '#shared/post-commit';
import { RestartTransaction } from './user-lock.ts';

type RebindParams = {
  wait: WaitRecord;
  run: RunRecord;
  recipientId: string;
  now: Date;
  post: PostCommit;
  log: Logger;
};

type RebindResult = 'unchanged' | 'rebound' | 'conflict_open_wait' | 'alias_conflict';

function validate(p: RebindParams): void {
  if (typeof p.recipientId !== 'string' || p.recipientId === '') {
    throw new RangeError(
      `rebindOnPromptSuccess: recipientId must be a non-empty string: ${JSON.stringify(p.recipientId)}`,
    );
  }
  if (!(p.now instanceof Date) || Number.isNaN(p.now.getTime())) {
    throw new RangeError(`rebindOnPromptSuccess: now must be a valid Date: ${String(p.now)}`);
  }
  if (p.run.id !== p.wait.runId) {
    throw new RangeError(
      `rebindOnPromptSuccess: run ${p.run.id} is not the run of wait ${p.wait.id} (${p.wait.runId})`,
    );
  }
}

// Runs in the prompt's send-success transaction (ADR-0002, ADR-0005), so conflicts never raise.
// May throw RestartTransaction: run it under withRestart.
export async function rebindOnPromptSuccess(tx: Tx, p: RebindParams): Promise<RebindResult> {
  validate(p);
  const { wait, run, recipientId, now, post, log } = p;
  if (recipientId === wait.contactIgsid) return 'unchanged';

  const oldKey: UserKey = {
    platform: wait.platform,
    accountId: wait.accountId,
    igsid: wait.contactIgsid,
  };
  const newKey: UserKey = { ...oldKey, igsid: recipientId };
  // Sorted order is the only thing that keeps two crossing rebinds from deadlocking.
  const [first, second] = oldKey.igsid < newKey.igsid ? [oldKey, newKey] : [newKey, oldKey];
  await lockUserKey(tx, first);
  await lockUserKey(tx, second);
  const reread = await getWait(tx, wait.id);
  if (reread === null) throw new Error(`rebindOnPromptSuccess: no wait with id ${wait.id}`);
  if (reread.contactIgsid !== wait.contactIgsid) {
    throw new RestartTransaction(
      `rebindOnPromptSuccess: wait ${wait.id} was re-keyed while locking`,
    );
  }
  // A closer may have promoted another wait while this transaction waited for the keys.
  if (reread.status !== 'open') return 'unchanged';

  if ((await findOpenWait(tx, newKey)) !== null) {
    // The wait keeps its provisional key and times out on it (K1 behaviour for this wait).
    post.add(() => {
      metrics.waitUnboundTotal.inc({ cause: 'rebind_conflict' });
      log.error(
        { waitId: wait.id, runId: run.id },
        'rebind skipped: the recipient key already holds an open wait',
      );
    });
    return 'conflict_open_wait';
  }

  const rekeyed = await rekeyWaits(tx, {
    platform: oldKey.platform,
    accountId: oldKey.accountId,
    oldIgsid: oldKey.igsid,
    newIgsid: newKey.igsid,
  });
  await rekeyRunsContact(
    tx,
    rekeyed.map((w) => w.runId),
    newKey.igsid,
  );

  // Keyed by the trigger author: that is the id every later comment resolves through.
  const alias = await insertAlias(tx, {
    id: randomUUID(),
    platform: oldKey.platform,
    accountId: oldKey.accountId,
    commentAuthorId: run.triggerAuthorId,
    igsid: newKey.igsid,
  });
  const aliasConflict = !alias.inserted && alias.storedIgsid !== newKey.igsid;

  await enqueue(tx, {
    kind: 'reroute_unmatched',
    body: { waitId: wait.id, aliasId: alias.aliasId },
    dedupeKey: rerouteKey(wait.id, alias.aliasId),
    accountId: wait.accountId,
    runAt: now,
    now,
    envelope: { runId: run.id, waitId: wait.id, accountId: wait.accountId },
  });

  if (aliasConflict) {
    // The re-key stands; only the alias cache keeps its stored igsid until the next rebind relearns it.
    post.add(() => {
      metrics.waitUnboundTotal.inc({ cause: 'rebind_conflict' });
      log.error(
        { waitId: wait.id, runId: run.id, aliasId: alias.aliasId, rekeyed: rekeyed.length },
        'rebind alias conflict: a different igsid is stored for the comment author',
      );
    });
    return 'alias_conflict';
  }
  post.add(() =>
    log.info(
      { waitId: wait.id, runId: run.id, aliasId: alias.aliasId, rekeyed: rekeyed.length },
      'wait rebound to the recipient id',
    ),
  );
  return 'rebound';
}
