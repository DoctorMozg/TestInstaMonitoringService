import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import type { Tx } from '#db/connection';
import type { PromptKind } from '#db/enums';
import { endRun, setRunContact, type RunRecord } from '#db/runs';
import { countQueued, findOpenWait, insertWait, type WaitRecord } from '#db/waits';
import { enqueue } from '#jobs/enqueue';
import { promptKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';
import { lockAuthorKey } from './user-lock.ts';

type OpenOrQueueResult = { outcome: 'opened' | 'queued' | 'queue_full'; wait: WaitRecord };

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

// The caller completes the step job; the run stays on its step unless the queue overflows.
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

  const wait = await insertWait(tx, { ...base, status: 'expired', endReason: 'queue_full' });
  // v1 onTimeout is always `end` (ADR-0004), so an overflow ends the run instead of branching.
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
        { runId: run.id, waitId: wait.id, expectedVersion: run.version },
        'queue_full: run moved concurrently, end skipped',
      ),
    );
  } else {
    post.add(() =>
      log.info({ runId: run.id, waitId: wait.id, queueCap }, 'wait queue full, run ended'),
    );
  }
  return { outcome: 'queue_full', wait };
}
