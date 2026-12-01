import type { Logger } from 'pino';
import type { Clock } from '#clock/clock';
import type { Tx } from '#db/connection';
import type { WaitEndReason } from '#db/enums';
import { advanceRun, getRun } from '#db/runs';
import { closeWaitCas, type WaitRecord } from '#db/waits';
import { enqueue } from '#jobs/enqueue';
import { stepKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';
import { endRunForWait, promoteNext, type PromotionConfig } from './promotion.ts';
import { lockWaitKey } from './user-lock.ts';

export type RunEffect =
  | { kind: 'advance'; hasNextStep: boolean; contextSet?: { key: string; value: string } }
  | { kind: 'end' };

type CloseWaitParams = {
  waitId: string;
  to: 'satisfied' | 'timed_out' | 'expired' | 'cancelled';
  endReason: WaitEndReason;
  runEffect: RunEffect;
  now: Date;
  clock: Clock;
  promotion: PromotionConfig;
  post: PostCommit;
  log: Logger;
};

function validate(p: Pick<CloseWaitParams, 'waitId' | 'now' | 'endReason' | 'runEffect'>): void {
  if (typeof p.waitId !== 'string' || p.waitId === '') {
    throw new RangeError(
      `closeWait: waitId must be a non-empty string: ${JSON.stringify(p.waitId)}`,
    );
  }
  if (!(p.now instanceof Date) || Number.isNaN(p.now.getTime())) {
    throw new RangeError(`closeWait: now must be a valid Date: ${String(p.now)}`);
  }
  // Only an answer moves the run forward; every other end reason ends it (ADR-0008 row 1).
  const wantsAdvance = p.endReason === 'answered';
  if ((p.runEffect.kind === 'advance') !== wantsAdvance) {
    throw new RangeError(
      `closeWait: end reason ${p.endReason} does not take run effect ${p.runEffect.kind}`,
    );
  }
}

async function advance(
  tx: Tx,
  p: {
    runId: string;
    effect: Extract<RunEffect, { kind: 'advance' }>;
    now: Date;
    post: PostCommit;
    log: Logger;
  },
): Promise<void> {
  const { runId, effect, now, post, log } = p;
  const run = await getRun(tx, runId);
  if (run === null) throw new Error(`closeWait: no run with id ${runId}`);
  const advanced = await advanceRun(tx, {
    id: run.id,
    expectedVersion: run.version,
    nextCursor: run.cursor + 1,
    ...(effect.contextSet === undefined ? {} : { contextSet: effect.contextSet }),
  });
  if (advanced === null) {
    post.add(() =>
      log.warn(
        { runId, expectedVersion: run.version, status: run.status },
        'run advance lost its CAS; the run was moved by another writer',
      ),
    );
    return;
  }
  if (!effect.hasNextStep) {
    // The answer is saved first, so a completed run keeps it.
    await endRunForWait(tx, { runId, waitEndReason: 'answered', now, post, log });
    return;
  }
  await enqueue(tx, {
    kind: 'execute_step',
    body: { runId, cursorSeq: advanced.cursorSeq },
    dedupeKey: stepKey(runId, advanced.cursorSeq),
    accountId: advanced.accountId,
    runAt: now,
    now,
    envelope: { runId, accountId: advanced.accountId },
  });
  post.add(() =>
    log.info({ runId, cursor: advanced.cursor, cursorSeq: advanced.cursorSeq }, 'run advanced'),
  );
}

async function settleLockedWait(
  tx: Tx,
  p: Pick<CloseWaitParams, 'waitId' | 'to' | 'endReason' | 'runEffect' | 'now' | 'post' | 'log'> & {
    from: ('open' | 'queued')[];
  },
): Promise<WaitRecord | null> {
  const { waitId, to, endReason, runEffect, now, post, log, from } = p;
  const closed = await closeWaitCas(tx, { id: waitId, from, to, endReason });
  if (closed === null) {
    post.add(() => log.debug({ waitId, to, endReason }, 'wait already closed; nothing to do'));
    return null;
  }
  post.add(() =>
    log.info({ waitId, runId: closed.runId, status: closed.status, endReason }, 'wait closed'),
  );

  if (runEffect.kind === 'advance') {
    await advance(tx, { runId: closed.runId, effect: runEffect, now, post, log });
  } else {
    await endRunForWait(tx, { runId: closed.runId, waitEndReason: endReason, now, post, log });
  }

  return closed;
}

// The promotion loop already holds the user, wait and run locks; it continues promotion itself.
export async function closeQueuedWindowGuard(
  tx: Tx,
  p: { waitId: string; now: Date; post: PostCommit; log: Logger },
): Promise<boolean> {
  const params = {
    ...p,
    to: 'expired' as const,
    endReason: 'window_guard' as const,
    runEffect: { kind: 'end' },
  } satisfies Pick<
    CloseWaitParams,
    'waitId' | 'now' | 'endReason' | 'runEffect' | 'to' | 'post' | 'log'
  >;
  validate(params);
  const closed = await settleLockedWait(tx, { ...params, from: ['queued'] });
  return closed !== null;
}

// The one closer of every wait (ADR-0002). May throw RestartTransaction: run it under withRestart.
export async function closeWait(tx: Tx, p: CloseWaitParams): Promise<'closed' | 'already_closed'> {
  validate(p);
  const { waitId, clock, promotion, post, log } = p;
  const locked = await lockWaitKey(tx, waitId);
  if (locked === null) throw new Error(`closeWait: no wait with id ${waitId}`);

  const closed = await settleLockedWait(tx, { ...p, from: ['open', 'queued'] });
  if (closed === null) return 'already_closed';

  await promoteNext(
    tx,
    { platform: closed.platform, accountId: closed.accountId, igsid: closed.contactIgsid },
    { clock, promotion, post, log },
  );
  return 'closed';
}
