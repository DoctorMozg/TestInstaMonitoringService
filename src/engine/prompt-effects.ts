import type { Logger } from 'pino';
import type { Clock } from '#clock/clock';
import type { Tx } from '#db/connection';
import { setPromptSent, type WaitRecord } from '#db/waits';
import { enqueue } from '#jobs/enqueue';
import { timeoutKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';
import { closeWait } from '#waits/closer';
import type { PromotionConfig } from '#waits/promotion';

export async function markPromptDelivered(
  tx: Tx,
  p: {
    wait: WaitRecord;
    timeoutMs: number;
    sentAt: Date;
    now: Date;
    post: PostCommit;
    log: Logger;
  },
): Promise<void> {
  if (!Number.isSafeInteger(p.timeoutMs) || p.timeoutMs <= 0)
    throw new RangeError(`markPromptDelivered: invalid timeoutMs ${String(p.timeoutMs)}`);
  const timeoutAt = new Date(p.sentAt.getTime() + p.timeoutMs);
  const wait = await setPromptSent(tx, { id: p.wait.id, promptSentAt: p.sentAt, timeoutAt });
  if (wait === null) return;
  await enqueue(tx, {
    kind: 'wait_timeout',
    body: { waitId: wait.id },
    dedupeKey: timeoutKey(wait.id),
    accountId: wait.accountId,
    runAt: timeoutAt,
    now: p.now,
    envelope: { runId: wait.runId, waitId: wait.id, accountId: wait.accountId },
  });
  p.post.add(() => p.log.info({ waitId: wait.id, runId: wait.runId }, 'prompt delivered'));
}

export async function failPrompt(
  tx: Tx,
  p: {
    waitId: string;
    errorClass: 'window_closed' | 'permanent' | 'expired';
    now: Date;
    clock: Clock;
    promotion: PromotionConfig;
    post: PostCommit;
    log: Logger;
  },
): Promise<void> {
  await closeWait(tx, {
    waitId: p.waitId,
    to: 'expired',
    endReason: p.errorClass === 'window_closed' ? 'window_closed' : 'send_failed',
    runEffect: { kind: 'end' },
    now: p.now,
    clock: p.clock,
    promotion: p.promotion,
    post: p.post,
    log: p.log,
  });
}
