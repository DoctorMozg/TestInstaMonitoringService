import type { OnDeadRegistry } from '#jobs/dead';
import type { Logger } from 'pino';
import type { Clock } from '#clock/clock';
import { pauseAccountUntil, takeToken, type BucketConfig } from '#db/accounts';
import { isCancellationPending } from '#db/cancellation-intents';
import { withTx, type Db, type Tx } from '#db/connection';
import { getLastInboundAt } from '#db/contacts';
import type { Channel } from '#db/enums';
import { getRun, lockRun, type RunRecord } from '#db/runs';
import {
  finishAttempt,
  insertFailedGuard,
  insertInFlight,
  latestBySendKey,
  type StepExecutionRecord,
} from '#db/step-executions';
import { getWait } from '#db/waits';
import { heartbeat } from '#jobs/heartbeat';
import type { ClaimedJob, FencedResult, JobLease } from '#jobs/port';
import { complete, fail, reschedule } from '#jobs/results';
import { PlatformError, type UsageInfo } from '#platform/port/errors';
import type { PlatformGateway } from '#platform/port/gateway';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { textHash } from '#shared/text';
import type { PromotionConfig } from '#waits/promotion';
import { lockWaitKey, RestartTransaction } from '#waits/user-lock';
import { decideAction } from './error-policy.ts';
import { checkWindow } from './guards.ts';
import { pauseEffects } from './send-errors.ts';

export type SendPurpose = 'step' | 'prompt' | 'retry_prompt';
export interface EngineConfig {
  skewMs: number;
  buckets: BucketConfig;
  adapterTimeoutMs: number;
  defaultThrottlePauseMs: number;
  abuse1996PauseMs: number;
  halfRateMs: number;
  usagePauseThreshold: number;
  inactiveRescheduleMs: number;
  ambiguousDmDelayMs: number;
  ambiguousReplyDelayMs: number;
  alreadyRepliedPattern: RegExp;
  promotion: PromotionConfig;
  queueCap: number;
}
export interface SendDeps {
  hooks: OnDeadRegistry;
  db: Db;
  clock: Clock;
  log: Logger;
  gateway: PlatformGateway;
  config: EngineConfig;
}
export interface SendRequest {
  job: ClaimedJob;
  signal: AbortSignal;
  purpose: SendPurpose;
  run: RunRecord;
  stepId: string;
  cursorSeq: number;
  channel: Channel;
  text: string;
  waitId?: string;
  retryAfterAmbiguous?: boolean;
  priorAmbiguousStartedAt?: Date;
}
export interface PurposeHandlers {
  onSuccess(
    tx: Tx,
    result: {
      attempt: StepExecutionRecord | null;
      externalId: string | null;
      recipientId: string | null;
      alreadyDone: boolean;
      deliveredUnknown: boolean;
      sentAtFallback?: Date;
    },
    post: PostCommit,
  ): Promise<void>;
  onTerminalFailure(
    tx: Tx,
    result: { errorClass: 'window_closed' | 'permanent' | 'expired' },
    post: PostCommit,
  ): Promise<void>;
}

class StaleLease extends Error {}
class PrepareChanged extends Error {}
const PREPARE_RETRY_DELAY_MS = 5_000;
const addMs = (now: Date, ms: number): Date => new Date(now.getTime() + ms);
function fenced(result: FencedResult): void {
  if (result === 'lease_lost') throw new StaleLease();
}
async function completeAfterEffect(tx: Tx, deps: SendDeps, lease: JobLease): Promise<void> {
  if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1 }))) throw new StaleLease();
  fenced(await complete(tx, lease, deps.clock.now()));
}
async function transaction<T>(
  deps: SendDeps,
  fn: (tx: Tx, post: PostCommit) => Promise<T>,
): Promise<T> {
  const post = new PostCommit();
  try {
    const result = await withTx(deps.db, (tx) => fn(tx, post));
    post.flush();
    return result;
  } catch (error) {
    post.discard();
    throw error;
  }
}

type Prepared = { attempt: StepExecutionRecord; run: RunRecord } | null;
async function prepare(
  deps: SendDeps,
  req: SendRequest,
  handlers: PurposeHandlers,
  lease: JobLease,
  key: string,
): Promise<Prepared> {
  return transaction(deps, async (tx, post) => {
    if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal: req.signal })))
      throw new StaleLease();
    const now = deps.clock.now();
    if (req.purpose !== 'step') {
      if (req.waitId === undefined || req.waitId === '')
        throw new RangeError('runAttempt: waitId required for prompt');
      if ((await getWait(tx, req.waitId))?.status !== 'open') {
        fenced(await complete(tx, lease, now));
        return null;
      }
    }
    const run = await getRun(tx, req.run.id);
    if (run === null) throw new Error(`runAttempt: run ${req.run.id} not found`);
    if (
      await isCancellationPending(tx, {
        automationId: run.automationId,
        versionId: run.automationVersionId,
        runId: run.id,
      })
    ) {
      if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal: req.signal })))
        throw new StaleLease();
      fenced(await reschedule(tx, lease, addMs(deps.clock.now(), 5000)));
      return null;
    }
    if (req.purpose === 'step' && (run.status !== 'active' || run.cursorSeq !== req.cursorSeq)) {
      const locked = await lockRun(tx, run.id);
      if (locked === null) throw new Error(`runAttempt: run ${run.id} not found`);
      if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal: req.signal })))
        throw new StaleLease();
      if (locked.status !== 'active' || locked.cursorSeq !== req.cursorSeq) {
        fenced(await complete(tx, lease, deps.clock.now()));
        return null;
      }
      throw new PrepareChanged();
    }
    const lastInboundAt = await getLastInboundAt(tx, {
      platform: run.platform,
      accountId: run.accountId,
      igsid: run.contactIgsid,
    });
    const window = checkWindow({
      channel: req.channel,
      purpose: req.purpose,
      now,
      triggerCommentAt: run.triggerCommentAt,
      lastInboundAt,
      skewMs: deps.config.skewMs,
    });
    const previous = await latestBySendKey(tx, key);
    const id = crypto.randomUUID();
    const base = {
      id,
      runId: run.id,
      stepId: req.stepId,
      cursorSeq: req.cursorSeq,
      sendKey: key,
      attempt: (previous?.attempt ?? 0) + 1,
      channel: req.channel,
      renderedTextHash: textHash(req.text),
      now,
    };
    if (!window.ok) {
      if (req.purpose === 'step') {
        const locked = await lockRun(tx, run.id);
        if (locked === null) throw new Error(`runAttempt: run ${run.id} not found`);
        if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal: req.signal })))
          throw new StaleLease();
        if (locked.status !== 'active' || locked.cursorSeq !== req.cursorSeq) {
          fenced(await complete(tx, lease, deps.clock.now()));
          return null;
        }
        const currentInboundAt = await getLastInboundAt(tx, {
          platform: locked.platform,
          accountId: locked.accountId,
          igsid: locked.contactIgsid,
        });
        if (
          checkWindow({
            channel: req.channel,
            purpose: req.purpose,
            now: deps.clock.now(),
            triggerCommentAt: locked.triggerCommentAt,
            lastInboundAt: currentInboundAt,
            skewMs: deps.config.skewMs,
          }).ok
        )
          throw new PrepareChanged();
      }
      if (req.purpose !== 'step') {
        const wait = await lockWaitKey(tx, req.waitId as string);
        if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal: req.signal })))
          throw new StaleLease();
        if (wait?.status !== 'open') {
          fenced(await complete(tx, lease, deps.clock.now()));
          return null;
        }
        const currentRun = await getRun(tx, run.id);
        if (currentRun === null) throw new Error(`runAttempt: run ${run.id} not found`);
        const currentInboundAt = await getLastInboundAt(tx, {
          platform: currentRun.platform,
          accountId: currentRun.accountId,
          igsid: currentRun.contactIgsid,
        });
        if (
          checkWindow({
            channel: req.channel,
            purpose: req.purpose,
            now: deps.clock.now(),
            triggerCommentAt: currentRun.triggerCommentAt,
            lastInboundAt: currentInboundAt,
            skewMs: deps.config.skewMs,
          }).ok
        )
          throw new PrepareChanged();
      }
      await insertFailedGuard(tx, { ...base, errorClass: window.errorClass });
      await handlers.onTerminalFailure(tx, { errorClass: window.errorClass }, post);
      await completeAfterEffect(tx, deps, lease);
      return null;
    }
    const token = await takeToken(tx, {
      accountId: run.accountId,
      bucket: req.channel === 'private_reply' ? 'pr' : 'send',
      now,
      buckets: deps.config.buckets,
      inactiveRescheduleMs: deps.config.inactiveRescheduleMs,
    });
    if (!token.ok) {
      if (req.purpose === 'step') {
        const locked = await lockRun(tx, run.id);
        if (locked === null) throw new Error(`runAttempt: run ${run.id} not found`);
        if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal: req.signal })))
          throw new StaleLease();
        if (locked.status !== 'active' || locked.cursorSeq !== req.cursorSeq) {
          fenced(await complete(tx, lease, deps.clock.now()));
          return null;
        }
      }
      if (token.reason === 'no_account') {
        post.add(() => metrics.sendNoAccountTotal.inc());
        deps.log.error({ accountId: run.accountId }, 'send account missing');
        await handlers.onTerminalFailure(tx, { errorClass: 'permanent' }, post);
        await completeAfterEffect(tx, deps, lease);
      } else
        fenced(
          await reschedule(
            tx,
            lease,
            token.retryAt ?? addMs(now, deps.config.inactiveRescheduleMs),
          ),
        );
      return null;
    }
    // A wait can close while token acquisition blocks. Hold the same key lock as the closer
    // through commit, and roll back the token if it has already closed.
    if (req.purpose !== 'step' && (await lockWaitKey(tx, req.waitId as string))?.status !== 'open')
      throw new PrepareChanged();
    const currentRun =
      req.purpose === 'step' ? await lockRun(tx, run.id) : await getRun(tx, run.id);
    if (currentRun === null) throw new Error(`runAttempt: run ${run.id} not found`);
    // Roll back the consumed token; the next transaction completes the stale job.
    if (
      req.purpose === 'step' &&
      (currentRun.status !== 'active' || currentRun.cursorSeq !== req.cursorSeq)
    )
      throw new PrepareChanged();
    const currentInboundAt = await getLastInboundAt(tx, {
      platform: currentRun.platform,
      accountId: currentRun.accountId,
      igsid: currentRun.contactIgsid,
    });
    // A token, user-key, or run lock can block past both the lease and the window.
    if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal: req.signal })))
      throw new StaleLease();
    const startedAt = deps.clock.now();
    const rechecked = checkWindow({
      channel: req.channel,
      purpose: req.purpose,
      now: startedAt,
      triggerCommentAt: currentRun.triggerCommentAt,
      lastInboundAt: currentInboundAt,
      skewMs: deps.config.skewMs,
    });
    if (!rechecked.ok) throw new PrepareChanged();
    await insertInFlight(tx, { ...base, now: startedAt });
    const attempt: StepExecutionRecord = {
      id,
      runId: run.id,
      stepId: req.stepId,
      cursorSeq: req.cursorSeq,
      sendKey: key,
      attempt: base.attempt,
      channel: req.channel,
      status: 'in_flight',
      startedAt,
      finishedAt: null,
      renderedTextHash: base.renderedTextHash,
      externalId: null,
      externalIdKind: null,
      recipientIgsid: null,
      errorClass: null,
      errorCode: null,
    };
    return { attempt, run: currentRun };
  });
}

interface Success {
  externalId: string;
  recipientId: string | null;
  usage: UsageInfo | null;
}
async function callGateway(deps: SendDeps, req: SendRequest, run: RunRecord): Promise<Success> {
  const signal = AbortSignal.any([req.signal, AbortSignal.timeout(deps.config.adapterTimeoutMs)]);
  if (req.channel === 'public_reply') {
    const value = await deps.gateway.replyToComment(
      { accountId: run.accountId, commentId: run.triggerCommentId, text: req.text },
      signal,
    );
    return { externalId: value.commentId, recipientId: null, usage: value.usage };
  }
  if (req.channel === 'private_reply') {
    const value = await deps.gateway.sendPrivateReply(
      {
        accountId: run.accountId,
        commentId: run.triggerCommentId,
        text: req.text,
        retryAfterAmbiguous: req.retryAfterAmbiguous ?? false,
      },
      signal,
    );
    return { externalId: value.messageId, recipientId: value.recipientId, usage: value.usage };
  }
  const value = await deps.gateway.sendMessage(
    { accountId: run.accountId, recipientIgsid: run.contactIgsid, text: req.text },
    signal,
  );
  return { externalId: value.messageId, recipientId: run.contactIgsid, usage: value.usage };
}

async function applyUsage(
  tx: Tx,
  deps: SendDeps,
  run: RunRecord,
  usage: UsageInfo | null,
  now: Date,
): Promise<void> {
  if (usage !== null && usage.maxPercent >= deps.config.usagePauseThreshold) {
    await pauseAccountUntil(tx, {
      accountId: run.accountId,
      until: addMs(now, usage.regainAccessMs ?? deps.config.defaultThrottlePauseMs),
      reason: 'usage',
    });
  }
}

async function settle(
  deps: SendDeps,
  req: SendRequest,
  handlers: PurposeHandlers,
  lease: JobLease,
  prepared: NonNullable<Prepared>,
  result: Success | PlatformError,
): Promise<void> {
  await transaction(deps, async (tx, post) => {
    if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1 }))) throw new StaleLease();
    const now = deps.clock.now();
    const { run, attempt } = prepared;
    const action = result instanceof PlatformError ? decideAction(result) : 'success';
    const success = action === 'success' || action === 'already_done';
    const status = success ? 'succeeded' : action === 'ambiguous' ? 'unknown' : 'failed';
    const externalId = result instanceof PlatformError ? null : result.externalId;
    const recipientId = result instanceof PlatformError ? null : result.recipientId;
    if (
      !(await finishAttempt(tx, {
        id: attempt.id,
        status,
        externalId,
        externalIdKind:
          externalId === null ? null : req.channel === 'public_reply' ? 'comment_id' : 'mid',
        recipientIgsid: recipientId,
        errorClass: result instanceof PlatformError ? result.errorClass : null,
        errorCode:
          result instanceof PlatformError && result.code !== null ? String(result.code) : null,
        now,
      }))
    )
      throw new StaleLease();
    await applyUsage(tx, deps, run, result.usage, now);
    if (success) {
      await handlers.onSuccess(
        tx,
        {
          attempt: {
            ...attempt,
            status,
            externalId,
            externalIdKind:
              externalId === null ? null : req.channel === 'public_reply' ? 'comment_id' : 'mid',
            recipientIgsid: recipientId,
            errorClass: result instanceof PlatformError ? result.errorClass : null,
            errorCode:
              result instanceof PlatformError && result.code !== null ? String(result.code) : null,
            finishedAt: now,
          },
          externalId,
          recipientId,
          alreadyDone: action === 'already_done',
          deliveredUnknown: false,
          ...(action === 'already_done'
            ? { sentAtFallback: req.priorAmbiguousStartedAt ?? attempt.startedAt }
            : {}),
        },
        post,
      );
      await completeAfterEffect(tx, deps, lease);
      return;
    }
    if (!(result instanceof PlatformError)) throw new Error('runAttempt: invalid error outcome');
    deps.log.warn(
      {
        errorClass: result.errorClass,
        code: result.code,
        subcode: result.subcode,
        phase: result.phase,
      },
      'platform send failed',
    );
    if (action === 'ambiguous' || action === 'retry') {
      const opts =
        action === 'ambiguous'
          ? {
              now,
              post,
              runAt: addMs(
                now,
                req.channel === 'public_reply'
                  ? deps.config.ambiguousReplyDelayMs
                  : deps.config.ambiguousDmDelayMs,
              ),
            }
          : { now, post };
      fenced(
        (await fail(tx, lease, { message: result.errorClass }, { ...opts, hooks: deps.hooks }))
          .result,
      );
      return;
    }
    if (action === 'fail_terminal' || action === 'reauth_and_fail') {
      if (action === 'reauth_and_fail')
        await pauseEffects.reauth_required(tx, {
          accountId: run.accountId,
          now,
          error: result,
          config: deps.config,
          post,
        });
      const errorClass =
        result.errorClass === 'window_closed' || result.errorClass === 'expired'
          ? result.errorClass
          : 'permanent';
      await handlers.onTerminalFailure(tx, { errorClass }, post);
      await completeAfterEffect(tx, deps, lease);
      return;
    }
    if (
      action === 'pause_account' ||
      action === 'pause_app' ||
      action === 'paused_abuse' ||
      action === 'pause_1996'
    ) {
      const next = await pauseEffects[action](tx, {
        accountId: run.accountId,
        now,
        error: result,
        config: deps.config,
        post,
      });
      if (action === 'paused_abuse' || action === 'pause_1996')
        deps.log.error({ accountId: run.accountId, action }, 'account abuse warning');
      fenced(await reschedule(tx, lease, next ?? addMs(now, deps.config.inactiveRescheduleMs)));
    }
  });
}

export async function runAttempt(
  deps: SendDeps,
  req: SendRequest,
  handlers: PurposeHandlers,
): Promise<void> {
  if (req.purpose === 'retry_prompt' && req.channel !== 'dm')
    throw new RangeError('runAttempt: retry_prompt channel must be dm');
  if (req.job.dedupeKey === null || req.job.dedupeKey === '')
    throw new RangeError('runAttempt: job dedupeKey required');
  const lease = { id: req.job.id, leaseToken: req.job.leaseToken };
  try {
    let prepared: Prepared;
    try {
      prepared = await prepare(deps, req, handlers, lease, req.job.dedupeKey);
    } catch (error) {
      if (!(error instanceof PrepareChanged) && !(error instanceof RestartTransaction)) throw error;
      try {
        prepared = await prepare(deps, req, handlers, lease, req.job.dedupeKey);
      } catch (retryError) {
        if (!(retryError instanceof PrepareChanged) && !(retryError instanceof RestartTransaction))
          throw retryError;
        const runAt = addMs(deps.clock.now(), PREPARE_RETRY_DELAY_MS);
        const deferred = await withTx(deps.db, (tx) => reschedule(tx, lease, runAt));
        fenced(deferred);
        deps.log.info({ jobId: lease.id }, 'send preparation deferred after concurrent change');
        return;
      }
    }
    if (prepared === null) return;
    let result: Success | PlatformError;
    try {
      result = await callGateway(deps, req, prepared.run);
    } catch (error) {
      if (error instanceof PlatformError) result = error;
      else if (
        req.signal.aborted ||
        (error instanceof Error && (error.name === 'AbortError' || error.name === 'TimeoutError'))
      ) {
        result = new PlatformError({
          errorClass: 'ambiguous',
          code: null,
          subcode: null,
          phase: 'after_write',
          httpStatus: null,
          action: null,
          usage: null,
          metaMessage: null,
        });
      } else throw error;
    }
    for (let attempt = 1; ; attempt++) {
      try {
        // A rekey needs a fresh transaction; never repeat the platform call.
        // oxlint-disable-next-line no-await-in-loop
        await settle(deps, req, handlers, lease, prepared, result);
        break;
      } catch (error) {
        if (!(error instanceof RestartTransaction) || attempt >= 3) throw error;
      }
    }
  } catch (error) {
    if (!(error instanceof StaleLease)) throw error;
    deps.log.warn({ jobId: lease.id }, 'discarded stale send result');
  }
}
