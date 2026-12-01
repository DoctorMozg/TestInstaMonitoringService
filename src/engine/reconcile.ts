import { withTx, type Tx } from '#db/connection';
import { isCancellationPending } from '#db/cancellation-intents';
import { claimMatchingEcho } from '#db/outbound-echoes';
import { getRun, lockRun, type RunRecord } from '#db/runs';
import {
  countUnknownForStep,
  earliestUnknownAttemptStart,
  latestBySendKey,
  markInFlightUnknown,
  markUnknownSucceeded,
  type StepExecutionRecord,
} from '#db/step-executions';
import { heartbeat } from '#jobs/heartbeat';
import type { JobLease } from '#jobs/port';
import { complete, fail, reschedule } from '#jobs/results';
import { PlatformError } from '#platform/port/errors';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { textHash } from '#shared/text';
import { lockWaitKey, RestartTransaction } from '#waits/user-lock';
import { runAttempt, type PurposeHandlers, type SendDeps, type SendRequest } from './send.ts';

class StaleReconcile extends Error {}

type Prepared =
  | { kind: 'done' }
  | { kind: 'send'; retryAfterAmbiguous: boolean; priorAmbiguousStartedAt?: Date }
  | { kind: 'read'; attempt: StepExecutionRecord; run: RunRecord };

async function transaction<T>(
  deps: SendDeps,
  fn: (tx: Tx, post: PostCommit) => Promise<T>,
): Promise<T> {
  for (let count = 1; ; count++) {
    const post = new PostCommit();
    try {
      // A rekey invalidates the lock; retry the whole transaction with a new collector.
      // oxlint-disable-next-line no-await-in-loop
      const result = await withTx(deps.db, (tx) => fn(tx, post));
      post.flush();
      return result;
    } catch (error) {
      post.discard();
      if (!(error instanceof RestartTransaction) || count >= 3) throw error;
    }
  }
}

async function fence(deps: SendDeps, req: SendRequest, tx: Tx): Promise<JobLease> {
  const lease = { id: req.job.id, leaseToken: req.job.leaseToken };
  if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1 }))) throw new StaleReconcile();
  return lease;
}

async function finish(
  deps: SendDeps,
  req: SendRequest,
  handlers: PurposeHandlers,
  tx: Tx,
  post: PostCommit,
  attempt: StepExecutionRecord,
  externalId: string | null,
  deliveredUnknown: boolean,
): Promise<void> {
  const now = deps.clock.now();
  const sentAtFallback = await earliestUnknownAttemptStart(tx, attempt.sendKey);
  if (sentAtFallback === null) throw new StaleReconcile();
  if (!deliveredUnknown) {
    if (
      !(await markUnknownSucceeded(tx, {
        id: attempt.id,
        externalId,
        externalIdKind: req.channel === 'public_reply' ? 'comment_id' : 'mid',
        now,
      }))
    )
      throw new StaleReconcile();
  } else {
    const current = await latestBySendKey(tx, attempt.sendKey);
    if (current?.id !== attempt.id || current.status !== 'unknown') throw new StaleReconcile();
  }
  await handlers.onSuccess(
    tx,
    {
      attempt,
      externalId,
      recipientId: null,
      alreadyDone: false,
      deliveredUnknown,
      sentAtFallback,
    },
    post,
  );
  const lease = await fence(deps, req, tx);
  if ((await complete(tx, lease, deps.clock.now())) !== 'ok') throw new StaleReconcile();
  if (deliveredUnknown && req.channel !== 'public_reply') {
    post.add(() => metrics.sendUnknownDeliveredTotal.inc({ channel: req.channel }));
    deps.log.error(
      { jobId: req.job.id, channel: req.channel },
      'ambiguous send treated as delivered',
    );
  }
}

async function prepare(
  deps: SendDeps,
  req: SendRequest,
  handlers: PurposeHandlers,
): Promise<Prepared> {
  return transaction(deps, async (tx, post) => {
    const lease = await fence(deps, req, tx);
    const pendingRun = await getRun(tx, req.run.id);
    if (pendingRun === null) throw new Error(`sendWithReconcile: run ${req.run.id} not found`);
    if (
      pendingRun.status === 'active' &&
      (await isCancellationPending(tx, {
        automationId: pendingRun.automationId,
        versionId: pendingRun.automationVersionId,
        runId: pendingRun.id,
      }))
    ) {
      await fence(deps, req, tx);
      if ((await reschedule(tx, lease, new Date(deps.clock.now().getTime() + 5000))) !== 'ok')
        throw new StaleReconcile();
      return { kind: 'done' };
    }
    if (req.purpose === 'step') {
      const run = await lockRun(tx, req.run.id);
      if (run === null) throw new Error(`sendWithReconcile: run ${req.run.id} not found`);
      await fence(deps, req, tx);
      if (run.status !== 'active' || run.cursorSeq !== req.cursorSeq) {
        const key = req.job.dedupeKey;
        if (key === null || key === '')
          throw new RangeError('sendWithReconcile: job dedupeKey required');
        const attempt = await latestBySendKey(tx, key);
        if (
          attempt?.status === 'in_flight' &&
          !(await markInFlightUnknown(tx, { id: attempt.id, now: deps.clock.now() }))
        )
          throw new StaleReconcile();
        await fence(deps, req, tx);
        if ((await complete(tx, lease, deps.clock.now())) !== 'ok') throw new StaleReconcile();
        return { kind: 'done' };
      }
    }
    const key = req.job.dedupeKey;
    if (key === null || key === '')
      throw new RangeError('sendWithReconcile: job dedupeKey required');
    let attempt = await latestBySendKey(tx, key);
    if (attempt === null || attempt.status === 'succeeded' || attempt.status === 'failed')
      return { kind: 'send', retryAfterAmbiguous: false };
    if (attempt.status === 'in_flight') {
      if (!(await markInFlightUnknown(tx, { id: attempt.id, now: deps.clock.now() })))
        throw new StaleReconcile();
      attempt = { ...attempt, status: 'unknown' };
    }
    if (req.purpose !== 'step') {
      if (req.waitId === undefined || req.waitId === '')
        throw new RangeError('sendWithReconcile: waitId required for prompt');
      const wait = await lockWaitKey(tx, req.waitId);
      await fence(deps, req, tx);
      if (wait?.status !== 'open') {
        if (
          (await complete(
            tx,
            { id: req.job.id, leaseToken: req.job.leaseToken },
            deps.clock.now(),
          )) !== 'ok'
        )
          throw new StaleReconcile();
        return { kind: 'done' };
      }
    }
    const run = await getRun(tx, req.run.id);
    if (run === null) throw new Error(`sendWithReconcile: run ${req.run.id} not found`);
    if (req.channel === 'public_reply') return { kind: 'read', attempt, run };
    if (req.channel === 'dm' && attempt.renderedTextHash !== null) {
      const echo = await claimMatchingEcho(tx, {
        accountId: run.accountId,
        recipientIgsid: run.contactIgsid,
        textHash: attempt.renderedTextHash,
        sentAtFrom: new Date(attempt.startedAt.getTime() - deps.config.skewMs),
        stepExecutionId: attempt.id,
      });
      if (echo !== null) {
        await finish(deps, req, handlers, tx, post, attempt, echo.mid, false);
        return { kind: 'done' };
      }
    }
    const count = await countUnknownForStep(tx, {
      runId: run.id,
      stepId: req.stepId,
      cursorSeq: req.cursorSeq,
    });
    if (count >= 2) {
      await finish(deps, req, handlers, tx, post, attempt, null, true);
      return { kind: 'done' };
    }
    return {
      kind: 'send',
      retryAfterAmbiguous: req.channel === 'private_reply',
      priorAmbiguousStartedAt: attempt.startedAt,
    };
  });
}

export async function sendWithReconcile(
  deps: SendDeps,
  req: SendRequest,
  handlers: PurposeHandlers,
): Promise<void> {
  try {
    let prepared: Prepared;
    try {
      prepared = await prepare(deps, req, handlers);
    } catch (error) {
      if (!(error instanceof RestartTransaction)) throw error;
      const lease = { id: req.job.id, leaseToken: req.job.leaseToken };
      const runAt = new Date(deps.clock.now().getTime() + 5000);
      if ((await withTx(deps.db, (tx) => reschedule(tx, lease, runAt))) !== 'ok')
        throw new StaleReconcile();
      deps.log.info({ jobId: lease.id }, 'reconciliation deferred after concurrent change');
      return;
    }
    if (prepared.kind === 'done') return;
    if (prepared.kind === 'send') {
      await runAttempt(
        deps,
        {
          ...req,
          retryAfterAmbiguous: prepared.retryAfterAmbiguous,
          ...(prepared.priorAmbiguousStartedAt === undefined
            ? {}
            : { priorAmbiguousStartedAt: prepared.priorAmbiguousStartedAt }),
        },
        handlers,
      );
      return;
    }
    let externalId: string | null;
    try {
      const replies = await deps.gateway.listCommentReplies(
        {
          accountId: prepared.run.accountId,
          commentId: prepared.run.triggerParentCommentId ?? prepared.run.triggerCommentId,
        },
        AbortSignal.any([req.signal, AbortSignal.timeout(deps.config.adapterTimeoutMs)]),
      );
      externalId =
        replies.find(
          (reply) =>
            reply.fromId === prepared.run.accountId &&
            textHash(reply.text) === prepared.attempt.renderedTextHash &&
            reply.timestamp.getTime() >= prepared.attempt.startedAt.getTime() - deps.config.skewMs,
        )?.id ?? null;
    } catch (error) {
      if (
        !(error instanceof PlatformError) &&
        !(error instanceof Error && (error.name === 'AbortError' || error.name === 'TimeoutError'))
      )
        throw error;
      await transaction(deps, async (tx, post) => {
        const lease = await fence(deps, req, tx);
        const current = await latestBySendKey(tx, prepared.attempt.sendKey);
        if (current?.id !== prepared.attempt.id || current.status !== 'unknown')
          throw new StaleReconcile();
        const now = deps.clock.now();
        const outcome = await fail(
          tx,
          lease,
          { message: 'reply reconciliation read failed' },
          {
            now,
            runAt: new Date(now.getTime() + deps.config.ambiguousReplyDelayMs),
            post,
            hooks: deps.hooks,
          },
        );
        if (outcome.result !== 'ok') throw new StaleReconcile();
      });
      return;
    }
    await transaction(deps, async (tx, post) => {
      await fence(deps, req, tx);
      await finish(
        deps,
        req,
        handlers,
        tx,
        post,
        prepared.attempt,
        externalId,
        externalId === null,
      );
    });
  } catch (error) {
    if (!(error instanceof StaleReconcile)) throw error;
    deps.log.warn({ jobId: req.job.id }, 'discarded stale reconcile result');
  }
}
