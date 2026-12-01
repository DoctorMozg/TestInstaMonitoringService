import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import type { Tx } from '#db/connection';
import { isCancellationPending } from '#db/cancellation-intents';
import type { PromptKind } from '#db/enums';
import { endRun, getRun, setRunContact, type RunRecord } from '#db/runs';
import { countQueued, findOpenWait, insertWait, type WaitRecord } from '#db/waits';
import { enqueue } from '#jobs/enqueue';
import { promptKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';
import { lockAuthorKey } from './user-lock.ts';

type OpenOrQueueResult =
  | { outcome: 'opened' | 'queued' | 'queue_full'; wait: WaitRecord }
  | { outcome: 'run_moved'; wait: null };

function validate(p: { stepId: string; now: Date; queueCap: number }): void {
  if (typeof p.stepId !== 'string' || p.stepId === '') {
    throw new RangeError(
      `openOrQueueWait: stepId must be a non-empty string: ${JSON.stringify(p.stepId)}`,
    );
  }
  if (!(p.now instanceof Date) || Number.isNaN(p.now.getTime())) {
    throw new RangeError(`openOrQueueWait: now must be a valid Date: ${String(p.now)}`);
  }
  if (!Number.isSafeInteger(p.queueCap) || p.queueCap < 0) {
    throw new RangeError(
      `openOrQueueWait: queueCap must be a non-negative integer: ${String(p.queueCap)}`,
    );
  }
}

// The caller completes the step job, even on run_moved; pass the run as read in this transaction.
// Logs go through post so a restarted or rolled-back attempt never reports a transition.
export async function openOrQueueWait(
  tx: Tx,
  p: {
    run: RunRecord;
    stepId: string;
    promptKind: PromptKind;
    now: Date;
    queueCap: number;
    post: PostCommit;
    log: Logger;
  },
): Promise<OpenOrQueueResult> {
  validate(p);
  const { run, stepId, promptKind, now, queueCap, post, log } = p;
  const key = await lockAuthorKey(tx, {
    platform: run.platform,
    accountId: run.accountId,
    fromId: run.triggerAuthorId,
  });
  // Re-read under the lock: catches writers that take the same lock, like cancel_runs (ADR-0003).
  // It does not fence writers that skip the lock; only the overflow CAS below does.
  const current = await getRun(tx, run.id);
  if (current === null) throw new Error(`openOrQueueWait: no run with id ${run.id}`);
  if (
    current.status !== 'active' ||
    current.version !== run.version ||
    (await isCancellationPending(tx, {
      automationId: current.automationId,
      versionId: current.automationVersionId,
      createdAt: current.createdAt,
    }))
  ) {
    post.add(() =>
      log.info(
        {
          runId: run.id,
          expectedVersion: run.version,
          version: current.version,
          status: current.status,
        },
        'wait not opened: run moved',
      ),
    );
    return { outcome: 'run_moved', wait: null };
  }
  // A run created before a rebind must never send to a stale id (ADR-0002).
  await setRunContact(tx, run.id, key.igsid);
  const base = { id: randomUUID(), runId: run.id, stepId, key, promptKind, now };

  if ((await findOpenWait(tx, key)) === null) {
    const wait = await insertWait(tx, { ...base, status: 'open' });
    await enqueue(tx, {
      kind: 'send_prompt',
      body: { waitId: wait.id },
      dedupeKey: promptKey(wait.id),
      accountId: run.accountId,
      runAt: now,
      now,
      envelope: { runId: run.id, waitId: wait.id, accountId: run.accountId },
    });
    post.add(() => log.info({ runId: run.id, waitId: wait.id }, 'wait opened'));
    return { outcome: 'opened', wait };
  }

  const queued = await countQueued(tx, key);
  if (queued < queueCap) {
    const wait = await insertWait(tx, { ...base, status: 'queued' });
    post.add(() => log.info({ runId: run.id, waitId: wait.id, queued: queued + 1 }, 'wait queued'));
    return { outcome: 'queued', wait };
  }

  // v1 onTimeout is always `end` (ADR-0004). Ending first means a lost CAS leaves no expired wait.
  const ended = await endRun(tx, {
    id: run.id,
    expectedVersion: run.version,
    status: 'ended',
    endReason: 'queue_full',
    now,
  });
  if (ended === null) {
    post.add(() =>
      log.warn(
        { runId: run.id, expectedVersion: run.version, queueCap },
        'wait not opened: run moved after re-read',
      ),
    );
    return { outcome: 'run_moved', wait: null };
  }
  const wait = await insertWait(tx, { ...base, status: 'expired', endReason: 'queue_full' });
  post.add(() =>
    log.info({ runId: run.id, waitId: wait.id, queueCap }, 'wait queue full, run ended'),
  );
  return { outcome: 'queue_full', wait };
}
