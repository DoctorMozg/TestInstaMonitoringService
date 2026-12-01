import { z } from 'zod';
import { parseStoredDefinition } from '#automations/definition';
import { durationMs } from '#automations/steps';
import { upcast } from '#automations/upcast';
import { getVersionById } from '#db/automations';
import { withTx } from '#db/connection';
import { getRun } from '#db/runs';
import { latestBySendKey, markInFlightUnknown } from '#db/step-executions';
import { getWait } from '#db/waits';
import { heartbeat } from '#jobs/heartbeat';
import { complete, release } from '#jobs/results';
import type { JobHandler } from '#jobs/runner';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { rebindOnPromptSuccess } from '#waits/rebind';
import { markPromptDelivered, failPrompt } from '../prompt-effects.ts';
import { sendWithReconcile } from '../reconcile.ts';
import type { PurposeHandlers, SendDeps } from '../send.ts';

class LeaseLost extends Error {}
const promptSchema = z.object({ waitId: z.string().min(1) });
const retrySchema = z.object({
  waitId: z.string().min(1),
  invalidCount: z.number().int().positive(),
});

export function createPromptHandler(deps: SendDeps, retry: boolean): JobHandler {
  return async ({ job, body, signal }) => {
    const { waitId } = (retry ? retrySchema : promptSchema).parse(body);
    const lease = { id: job.id, leaseToken: job.leaseToken };
    const wait = await withTx(deps.db, (tx) => getWait(tx, waitId));
    if (wait === null) throw new Error(`prompt: wait ${waitId} missing`);
    const finishClosed = async (): Promise<void> => {
      try {
        await withTx(deps.db, async (tx) => {
          if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
            throw new LeaseLost();
          const key = job.dedupeKey;
          if (key === null || key === '') throw new RangeError('prompt: job dedupeKey required');
          const attempt = await latestBySendKey(tx, key);
          if (
            attempt?.status === 'in_flight' &&
            !(await markInFlightUnknown(tx, { id: attempt.id, now: deps.clock.now() }))
          )
            throw new Error(`prompt: attempt ${attempt.id} moved`);
          if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
            throw new LeaseLost();
          if ((await complete(tx, lease, deps.clock.now())) !== 'ok') throw new LeaseLost();
        });
      } catch (error) {
        if (!(error instanceof LeaseLost)) throw error;
        deps.log.warn({ jobId: job.id }, 'prompt no-op lease lost');
      }
    };
    if (wait.status !== 'open') {
      await finishClosed();
      return;
    }
    const run = await withTx(deps.db, (tx) => getRun(tx, wait.runId));
    if (run === null) throw new Error(`prompt: run ${wait.runId} missing`);
    const version = await withTx(deps.db, (tx) => getVersionById(tx, run.automationVersionId));
    if (version === null) throw new Error(`prompt: version ${run.automationVersionId} missing`);
    const parsed = parseStoredDefinition(version.definition);
    if (!parsed.ok) {
      const post = new PostCommit();
      try {
        const result = await withTx(deps.db, (tx) =>
          release(tx, lease, { now: deps.clock.now(), post, hooks: deps.hooks }),
        );
        if (result.result !== 'ok') {
          post.discard();
          deps.log.warn({ jobId: job.id }, 'prompt release lease lost');
          return;
        }
        post.add(() => metrics.definitionReparseFailuresTotal.inc());
        post.add(() =>
          deps.log.error(
            { automationId: run.automationId, versionId: run.automationVersionId, jobId: job.id },
            'stored definition failed reparse',
          ),
        );
        post.flush();
      } catch (error) {
        post.discard();
        throw error;
      }
      return;
    }
    const definition = upcast(parsed.definition);
    const step = definition.steps[run.cursor];
    if (step?.type !== 'collect_input' || step.id !== wait.stepId) {
      const current = await withTx(deps.db, (tx) => getWait(tx, waitId));
      if (current !== null && current.status !== 'open') {
        await finishClosed();
        return;
      }
      throw new Error(`prompt: wait ${wait.id} does not match run ${run.id} cursor ${run.cursor}`);
    }
    const handlers: PurposeHandlers = {
      onSuccess: async (tx, result, post) => {
        if (retry) return;
        const current = await getWait(tx, wait.id);
        if (current === null) throw new Error(`prompt: wait ${wait.id} missing`);
        if (current.status !== 'open') return;
        const currentRun = await getRun(tx, current.runId);
        if (currentRun === null) throw new Error(`prompt: run ${current.runId} missing`);
        const now = deps.clock.now();
        if (current.promptKind === 'private_reply' && result.recipientId !== null) {
          await rebindOnPromptSuccess(tx, {
            wait: current,
            run: currentRun,
            recipientId: result.recipientId,
            now,
            post,
            log: deps.log,
          });
        } else if (current.promptKind === 'private_reply' && result.alreadyDone) {
          post.add(() => metrics.waitUnboundTotal.inc({ cause: 'already_done' }));
          post.add(() =>
            deps.log.warn(
              { waitId: current.id, runId: current.runId },
              'prompt recipient not bound',
            ),
          );
        }
        await markPromptDelivered(tx, {
          wait: current,
          timeoutMs: durationMs(step.timeout),
          sentAt: result.sentAtFallback ?? now,
          now,
          post,
          log: deps.log,
        });
      },
      onTerminalFailure: async (tx, failure, post) => {
        await failPrompt(tx, {
          waitId: wait.id,
          errorClass: failure.errorClass,
          now: deps.clock.now(),
          clock: deps.clock,
          promotion: deps.config.promotion,
          post,
          log: deps.log,
        });
      },
    };
    await sendWithReconcile(
      deps,
      {
        job,
        signal,
        purpose: retry ? 'retry_prompt' : 'prompt',
        run,
        stepId: wait.stepId,
        cursorSeq: run.cursorSeq,
        channel: retry ? 'dm' : wait.promptKind,
        text: retry ? step.retryMessage : step.prompt,
        waitId,
      },
      handlers,
    );
  };
}

export function createSendPromptHandler(deps: SendDeps): JobHandler {
  return createPromptHandler(deps, false);
}
