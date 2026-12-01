import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import {
  parseDefinitionForPublish,
  parseStoredDefinition,
  type StepV1,
} from '#automations/definition';
import { upcast } from '#automations/upcast';
import { VALIDATORS } from '#automations/validators';
import { getVersionById } from '#db/automations';
import { isCancellationPending } from '#db/cancellation-intents';
import type { Tx } from '#db/connection';
import { upsertInboundContact } from '#db/contacts';
import { PLATFORMS, type RoutingOutcome } from '#db/enums';
import type { InboxEventRecord } from '#db/inbox-events';
import { getRun, type RunRecord } from '#db/runs';
import { earliestAttemptStart } from '#db/step-executions';
import { findOpenWait, incrementInvalid, type WaitRecord } from '#db/waits';
import { enqueue } from '#jobs/enqueue';
import { retryKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';
import { closeWait } from '#waits/closer';
import { acceptsDm } from '#waits/timestamp-rule';
import { lockSenderKey } from '#waits/user-lock';
import { ReparseFailure, type RoutingDeps } from './comment-routing.ts';

type CollectStep = Extract<StepV1, { type: 'collect_input' }>;
type WaitContext = { run: RunRecord; step: CollectStep; hasNextStep: boolean };
class WaitInvariantError extends Error {
  override name = 'WaitInvariantError';
}
const messagePayload = z.object({
  item: z.object({
    message: z
      .object({
        mid: z.string().min(1),
        text: z.string().optional(),
        attachments: z.unknown().optional(),
      })
      .refine(
        (message) =>
          message.text !== undefined ||
          (Array.isArray(message.attachments) && message.attachments.length > 0),
      ),
  }),
});

export function messageText(event: InboxEventRecord): string | undefined {
  if (event.eventKind !== 'message')
    throw new RangeError(`messageText: event ${event.id} is not a message`);
  return messagePayload.parse(event.payload).item.message.text;
}

export async function loadWaitContext(tx: Tx, wait: WaitRecord): Promise<WaitContext> {
  const run = await getRun(tx, wait.runId);
  if (run === null) throw new Error(`loadWaitContext: missing run ${wait.runId}`);
  const version = await getVersionById(tx, run.automationVersionId);
  const parsed = parseStoredDefinition(version?.definition);
  if (!parsed.ok) {
    const result = parseDefinitionForPublish(version?.definition);
    throw new ReparseFailure({
      automationId: run.automationId,
      versionId: run.automationVersionId,
      issuePaths: result.ok ? [] : result.issues.map((issue) => issue.path.map(String).join('.')),
    });
  }
  const definition = upcast(parsed.definition);
  const step = definition.steps[run.cursor];
  if (step === undefined || step.type !== 'collect_input' || step.id !== wait.stepId) {
    throw new WaitInvariantError(
      `loadWaitContext: wait ${wait.id} does not match run ${run.id} at cursor ${String(run.cursor)}`,
    );
  }
  return { run, step, hasNextStep: run.cursor + 1 < definition.steps.length };
}

export async function answerWait(
  tx: Tx,
  deps: RoutingDeps,
  wait: WaitRecord,
  context: WaitContext,
  value: string,
  post: PostCommit,
): Promise<void> {
  await closeWait(tx, {
    waitId: wait.id,
    to: 'satisfied',
    endReason: 'answered',
    runEffect: {
      kind: 'advance',
      hasNextStep: context.hasNextStep,
      contextSet: { key: context.step.saveAs, value },
    },
    now: deps.clock.now(),
    clock: deps.clock,
    promotion: deps.config.promotion,
    post,
    log: deps.log,
  });
}

export async function rejectWait(
  tx: Tx,
  deps: RoutingDeps,
  wait: WaitRecord,
  context: WaitContext,
  post: PostCommit,
): Promise<boolean> {
  const count = await incrementInvalid(tx, wait.id);
  if (count === null) return false;
  const now = deps.clock.now();
  if (count > context.step.maxRetries) {
    await closeWait(tx, {
      waitId: wait.id,
      to: 'expired',
      endReason: 'invalid_exhausted',
      runEffect: { kind: 'end' },
      now,
      clock: deps.clock,
      promotion: deps.config.promotion,
      post,
      log: deps.log,
    });
  } else {
    await enqueue(tx, {
      kind: 'send_retry_prompt',
      body: { waitId: wait.id, invalidCount: count },
      dedupeKey: retryKey(wait.id, count),
      accountId: wait.accountId,
      envelope: { runId: wait.runId, waitId: wait.id, accountId: wait.accountId },
      runAt: now,
      now,
    });
  }
  return true;
}

export async function routeDm(
  tx: Tx,
  deps: RoutingDeps,
  event: InboxEventRecord,
  post: PostCommit,
): Promise<RoutingOutcome | null> {
  const text = messageText(event);
  const platform = PLATFORMS.find((value) => value === event.platform);
  if (platform === undefined || event.accountId === null || event.senderId === null) {
    throw new RangeError(`routeDm: event ${event.id} has invalid platform, account or sender`);
  }
  const key = { platform, accountId: event.accountId, igsid: event.senderId };
  await lockSenderKey(tx, key);
  await upsertInboundContact(tx, { id: randomUUID(), key, lastInboundAt: event.eventAt });
  // Attachment-only messages cannot satisfy a text validator and must not enter replay.
  if (text === undefined) return null;
  const wait = await findOpenWait(tx, key);
  if (wait === null) return 'unmatched';
  const run = await getRun(tx, wait.runId);
  if (run === null) throw new Error(`routeDm: missing run ${wait.runId}`);
  if (
    await isCancellationPending(tx, {
      automationId: run.automationId,
      versionId: run.automationVersionId,
      createdAt: run.createdAt,
    })
  )
    return 'unmatched';
  const earliest = await earliestAttemptStart(tx, { runId: run.id, cursorSeq: run.cursorSeq });
  if (
    !acceptsDm({
      dmEventAt: event.eventAt,
      earliestPromptStartedAt: earliest,
      skewMs: deps.config.skewMs,
    })
  )
    return 'unmatched';
  const context = await loadWaitContext(tx, wait);
  const result = VALIDATORS[context.step.validator].validate(text);
  if (result.ok) {
    await answerWait(tx, deps, wait, context, result.value, post);
    return 'answered';
  }
  return (await rejectWait(tx, deps, wait, context, post)) ? 'invalid' : 'unmatched';
}
