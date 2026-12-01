import type { Logger } from 'pino';
import type { Clock } from '#clock/clock';
import type { Tx } from '#db/connection';
import { getLastInboundAt } from '#db/contacts';
import { isCancellationPending } from '#db/cancellation-intents';
import type { PromptKind, RunEndReason, WaitEndReason } from '#db/enums';
import type { UserKey } from '#db/locks';
import { endRun, getRun, lockRun, type RunRecord } from '#db/runs';
import {
  closeWaitCas,
  findOpenWait,
  findPromotableQueued,
  lockWait,
  openQueuedWait,
  type WaitRecord,
} from '#db/waits';
import { enqueue } from '#jobs/enqueue';
import { promptKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';
import { RestartTransaction } from './user-lock.ts';

export type PromotionConfig = { quietMs: number; skewMs: number };

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

// Same windows as the engine's checkWindow; restated because waits/ may not import engine/.
const WINDOW_MS = { private_reply: 7 * DAY_MS, dm: DAY_MS } as const satisfies Record<
  PromptKind,
  number
>;

// ADR-0008 row 1: how each wait end reason settles its run. `answered` applies only past the last step.
const RUN_END_BY_WAIT_END = {
  answered: { status: 'ended', endReason: 'completed' },
  timed_out: { status: 'ended', endReason: 'timed_out' },
  invalid_exhausted: { status: 'ended', endReason: 'invalid_exhausted' },
  queue_full: { status: 'ended', endReason: 'queue_full' },
  window_guard: { status: 'ended', endReason: 'window_guard' },
  // policy_migration -> expired: the wait closes expired and the run ends ended (ADR-0002 implies it).
  policy_migration: { status: 'ended', endReason: 'policy_migration' },
  send_failed: { status: 'failed', endReason: 'send_failed' },
  window_closed: { status: 'failed', endReason: 'window_closed' },
  cancelled: { status: 'cancelled', endReason: 'cancelled' },
} as const satisfies Record<
  WaitEndReason,
  { status: 'ended' | 'failed' | 'cancelled'; endReason: RunEndReason }
>;

function assertValidDate(fn: string, name: string, value: Date): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new RangeError(`${fn}: ${name} must be a valid Date: ${String(value)}`);
  }
}

function assertPromotionConfig(fn: string, config: PromotionConfig): void {
  for (const field of ['quietMs', 'skewMs'] as const) {
    const value = config[field];
    if (!Number.isFinite(value) || value < 0) {
      throw new RangeError(
        `${fn}: promotion.${field} must be a finite non-negative number: ${String(value)}`,
      );
    }
  }
}

// Ends the run the way the wait's end reason pairs with, by CAS on the version read under the lock.
export async function endRunForWait(
  tx: Tx,
  p: { runId: string; waitEndReason: WaitEndReason; now: Date; post: PostCommit; log: Logger },
): Promise<RunRecord | null> {
  const { runId, waitEndReason, now, post, log } = p;
  const run = await getRun(tx, runId);
  if (run === null) throw new Error(`endRunForWait: no run with id ${runId}`);
  const target = RUN_END_BY_WAIT_END[waitEndReason];
  const ended = await endRun(tx, {
    id: run.id,
    expectedVersion: run.version,
    status: target.status,
    endReason: target.endReason,
    now,
  });
  if (ended === null) {
    post.add(() =>
      log.warn(
        { runId, expectedVersion: run.version, status: run.status, waitEndReason },
        'run end lost its CAS; the run was settled by another writer',
      ),
    );
    return null;
  }
  post.add(() =>
    log.info({ runId, status: ended.status, endReason: ended.endReason }, 'run ended by its wait'),
  );
  return ended;
}

function windowOpen(wait: WaitRecord, reference: Date | null, now: Date, skewMs: number): boolean {
  if (reference === null) return false;
  return now.getTime() - reference.getTime() < WINDOW_MS[wait.promptKind] - skewMs;
}

// The caller holds the key's lock. Returns the promoted wait, or null when none qualifies.
export async function promoteNext(
  tx: Tx,
  key: UserKey,
  p: { clock: Clock; promotion: PromotionConfig; post: PostCommit; log: Logger },
): Promise<WaitRecord | null> {
  const { clock, promotion, post, log } = p;
  assertPromotionConfig('promoteNext', promotion);
  if ((await findOpenWait(tx, key)) !== null) return null;

  // Candidates go one at a time, oldest first: each outcome decides whether the next is reached.
  /* oxlint-disable no-await-in-loop */
  for (;;) {
    const candidate = await findPromotableQueued(tx, key);
    if (candidate === null) return null;
    // Lock wait then run under the user-key lock, and re-read both after any contention.
    const wait = await lockWait(tx, candidate.id);
    if (wait === null || wait.status !== 'queued') continue;
    if (
      wait.platform !== key.platform ||
      wait.accountId !== key.accountId ||
      wait.contactIgsid !== key.igsid
    )
      throw new RestartTransaction(
        `promoteNext: queued wait ${wait.id} moved outside its user key`,
      );
    const run = await lockRun(tx, wait.runId);
    if (run === null) throw new Error(`promoteNext: run ${wait.runId} missing`);
    if (run.status !== 'active') continue;
    if (
      await isCancellationPending(tx, {
        automationId: run.automationId,
        versionId: run.automationVersionId,
        createdAt: run.createdAt,
      })
    )
      continue;
    const reference =
      wait.promptKind === 'dm' ? await getLastInboundAt(tx, key) : run.triggerCommentAt;
    const now = clock.now();
    assertValidDate('promoteNext', 'now', now);
    if (!windowOpen(wait, reference, now, promotion.skewMs)) {
      const expired = await closeWaitCas(tx, {
        id: candidate.id,
        from: ['queued'],
        to: 'expired',
        endReason: 'window_guard',
      });
      if (expired === null) continue;
      post.add(() =>
        log.info(
          { waitId: candidate.id, runId: candidate.runId, promptKind: candidate.promptKind },
          'queued wait expired by its window guard',
        ),
      );
      // v1 onTimeout is always `end` (ADR-0004).
      await endRunForWait(tx, {
        runId: candidate.runId,
        waitEndReason: 'window_guard',
        now,
        post,
        log,
      });
      continue;
    }

    const opened = await openQueuedWait(tx, { id: candidate.id, now });
    if (opened === null) continue;
    await enqueue(tx, {
      kind: 'send_prompt',
      body: { waitId: opened.id },
      dedupeKey: promptKey(opened.id),
      accountId: opened.accountId,
      // The quiet period lets a late follow-up to the previous prompt fail the timestamp rule.
      runAt: new Date(now.getTime() + promotion.quietMs),
      now,
      envelope: { runId: opened.runId, waitId: opened.id, accountId: opened.accountId },
    });
    post.add(() => log.info({ waitId: opened.id, runId: opened.runId }, 'queued wait promoted'));
    return opened;
  }
  /* oxlint-enable no-await-in-loop */
}
