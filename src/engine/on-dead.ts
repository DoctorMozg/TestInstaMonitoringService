import type { Logger } from 'pino';
import type { Clock } from '#clock/clock';
import { durationMs } from '#automations/steps';
import { getVersionById, readRawStepType } from '#db/automations';
import { isCancellationPending } from '#db/cancellation-intents';
import type { Tx } from '#db/connection';
import { endRun, lockRun, type RunRecord } from '#db/runs';
import { recordDeadReplyUnknown } from '#db/step-outcomes';
import {
  earliestUnknownAttemptStart,
  latestBySendKey,
  markInFlightUnknown,
  type StepExecutionRecord,
} from '#db/step-executions';
import { getWait, lockWait } from '#db/waits';
import { registerOnDead } from '#jobs/dead';
import { SEND_KINDS, stepKey, type JobKind } from '#jobs/kinds';
import type { DeadJobInfo, OnDeadHook } from '#jobs/port';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { advanceStep } from './advance.ts';
import { failPrompt, markPromptDelivered } from './prompt-effects.ts';
import type { EngineConfig } from './send.ts';
import { lockWaitKey } from '#waits/user-lock';

type Dependencies = { log: Logger; config: EngineConfig; clock: Clock };
const DEFAULT_TIMEOUT_MS = durationMs('24h');
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

async function rawTimeout(tx: Tx, run: RunRecord, log: Logger): Promise<number> {
  const version = await getVersionById(tx, run.automationVersionId);
  const def = version?.definition;
  const steps = typeof def === 'object' && def !== null && 'steps' in def ? def.steps : null;
  const step: unknown = Array.isArray(steps) ? steps[run.cursor] : null;
  const timeout =
    typeof step === 'object' && step !== null && 'timeout' in step ? step.timeout : null;
  if (typeof timeout === 'string' && /^[1-9][0-9]*h$/.test(timeout)) {
    const value = durationMs(timeout);
    if (Number.isSafeInteger(value) && value > 0 && value <= 72 * 3600000) return value;
  }
  log.error({ runId: run.id }, 'prompt timeout missing or unreadable; using 24h');
  return DEFAULT_TIMEOUT_MS;
}

async function advance(
  tx: Tx,
  run: RunRecord,
  now: Date,
  post: PostCommit,
  log: Logger,
): Promise<void> {
  const hasNextStep = (await readRawStepType(tx, run.automationVersionId, run.cursor + 1)) !== null;
  await advanceStep(tx, { run, hasNextStep, now, post, log });
}

async function settle(tx: Tx, job: DeadJobInfo, now: Date, deps: Dependencies): Promise<void> {
  const { log, config } = deps;
  log.error({ jobId: job.id, kind: job.kind }, 'send job reached dead');
  if (!job.dedupeKey) {
    log.error({ jobId: job.id, kind: job.kind }, 'dead send job has missing send key');
    return;
  }
  const attempt = await latestBySendKey(tx, job.dedupeKey);
  const unknown =
    attempt !== null && (attempt.status === 'unknown' || attempt.status === 'in_flight');
  if (
    attempt?.status === 'in_flight' &&
    !(await markInFlightUnknown(tx, { id: attempt.id, now }))
  ) {
    throw new Error(`onDead: attempt ${attempt.id} moved during settlement`);
  }
  if (
    !job.envelope.runId ||
    job.envelope.runId.length !== 36 ||
    !UUID_PATTERN.test(job.envelope.runId)
  ) {
    log.error({ jobId: job.id, kind: job.kind }, 'dead send job has invalid run envelope');
    return;
  }
  const waitId = job.kind === 'execute_step' ? null : job.envelope.waitId;
  if (job.kind !== 'execute_step') {
    if (!waitId || waitId.length !== 36 || !UUID_PATTERN.test(waitId)) {
      log.error({ jobId: job.id, kind: job.kind }, 'dead prompt job has invalid wait envelope');
      return;
    }
    if ((await lockWaitKey(tx, waitId)) === null) return;
  }
  const run = await lockRun(tx, job.envelope.runId);
  if (run === null || run.status !== 'active') return;
  if (job.kind === 'execute_step' && job.dedupeKey !== stepKey(run.id, run.cursorSeq)) return;
  if (
    await isCancellationPending(tx, {
      automationId: run.automationId,
      versionId: run.automationVersionId,
      runId: run.id,
    })
  ) {
    if (job.kind === 'execute_step') {
      const type = await readRawStepType(tx, run.automationVersionId, run.cursor);
      await recordReplyIfNeeded(tx, job, run, attempt, type, now, deps);
    }
    return;
  }
  const post = new PostCommit();
  if (job.kind === 'execute_step') {
    await settleStep(tx, job, run, attempt, unknown, now, post, deps);
  } else {
    if (waitId === null || waitId === undefined) return;
    // A row lock keeps a closed wait from being counted as delivered. Terminal failures
    // use closeWait's user-key-first ordering instead.
    const wait = unknown ? await lockWait(tx, waitId) : await getWait(tx, waitId);
    if (wait === null || wait.status !== 'open' || wait.runId !== run.id) return;
    if (unknown && attempt !== null) {
      if (job.kind === 'send_prompt') {
        const sentAt = (await earliestUnknownAttemptStart(tx, job.dedupeKey)) ?? attempt.startedAt;
        await markPromptDelivered(tx, {
          wait,
          timeoutMs: await rawTimeout(tx, run, log),
          sentAt,
          now,
          post,
          log,
        });
      }
      post.add(() => metrics.sendUnknownDeliveredTotal.inc({ channel: attempt.channel }));
    } else {
      await failPrompt(tx, {
        waitId,
        errorClass: 'permanent',
        now,
        clock: deps.clock,
        promotion: config.promotion,
        post,
        log,
      });
    }
  }
  // The hook API has no post-commit channel, so a later outer rollback may over-count.
  post.flush();
}

async function recordReplyIfNeeded(
  tx: Tx,
  job: DeadJobInfo,
  run: RunRecord,
  attempt: StepExecutionRecord | null,
  type: string | null,
  now: Date,
  deps: Dependencies,
): Promise<void> {
  if (type !== 'reply_comment' || (attempt !== null && attempt.status !== 'failed')) return;
  const definition = (await getVersionById(tx, run.automationVersionId))?.definition;
  const steps =
    typeof definition === 'object' && definition !== null && 'steps' in definition
      ? definition.steps
      : null;
  const rawStep: unknown = Array.isArray(steps) ? steps[run.cursor] : null;
  const rawId =
    typeof rawStep === 'object' && rawStep !== null && 'id' in rawStep ? rawStep.id : null;
  const validId = typeof rawId === 'string' && rawId.length > 0;
  if (!validId)
    deps.log.error(
      { jobId: job.id, runId: run.id, cursor: run.cursor },
      'dead reply step has missing raw ID',
    );
  // A malformed stored definition cannot supply an ID; keep the cursor visible in its place.
  const stepId = validId ? rawId : `missing-step-id:${String(run.cursor)}`;
  if (job.dedupeKey === null) throw new Error(`onDead: missing send key for job ${job.id}`);
  await recordDeadReplyUnknown(tx, {
    runId: run.id,
    cursorSeq: run.cursorSeq,
    stepId,
    sendKey: job.dedupeKey,
    now,
  });
}

async function settleStep(
  tx: Tx,
  job: DeadJobInfo,
  run: RunRecord,
  attempt: StepExecutionRecord | null,
  unknown: boolean,
  now: Date,
  post: PostCommit,
  deps: Dependencies,
): Promise<void> {
  const type = await readRawStepType(tx, run.automationVersionId, run.cursor);
  if (type !== 'reply_comment' && type !== 'send_message' && type !== 'collect_input') {
    deps.log.error({ jobId: job.id, runId: run.id }, 'dead step has missing or unknown type');
  }
  await recordReplyIfNeeded(tx, job, run, attempt, type, now, deps);
  if (
    type === 'reply_comment' ||
    (unknown && (type === 'send_message' || type === 'collect_input'))
  ) {
    if (unknown && attempt !== null)
      post.add(() => metrics.sendUnknownDeliveredTotal.inc({ channel: attempt.channel }));
    await advance(tx, run, now, post, deps.log);
    return;
  }
  await endRun(tx, {
    id: run.id,
    expectedVersion: run.version,
    status: 'failed',
    endReason: 'send_failed',
    now,
  });
}

export function registerEngineOnDead(
  hooks: Map<JobKind, OnDeadHook>,
  deps: Dependencies,
): readonly JobKind[] {
  for (const kind of SEND_KINDS)
    registerOnDead(hooks, kind, (tx, job, now) => settle(tx, job, now, deps));
  return SEND_KINDS;
}
