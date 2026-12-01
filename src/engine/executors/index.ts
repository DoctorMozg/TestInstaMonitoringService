import type { StepType } from '#automations/steps';
import { renderTemplate } from '#automations/templates';
import { getRun, endRun } from '#db/runs';
import { withTx } from '#db/connection';
import { complete, reschedule } from '#jobs/results';
import { PostCommit } from '#shared/post-commit';
import { openOrQueueWait } from '#waits/open-wait';
import { RestartTransaction, withRestart } from '#waits/user-lock';
import { advanceStep } from '../advance.ts';
import { channelForStep } from '../channel.ts';
import { sendWithReconcile } from '../reconcile.ts';
import type { PurposeHandlers } from '../send.ts';
import type { StepExecContext, StepExecutor } from './types.ts';

class LeaseLost extends Error {}
const DEFER_MS = 5000;

async function sendStep(ctx: StepExecContext): Promise<void> {
  const { deps, run, step, definition, cursor, job, signal } = ctx;
  if (step.type === 'collect_input') throw new Error('sendStep: collect_input is not a send');
  const values: Record<string, string> = Object.create(null) as Record<string, string>;
  for (const [key, value] of Object.entries(run.context)) {
    if (typeof value === 'string') values[key] = value;
  }
  const advance: PurposeHandlers['onSuccess'] = async (tx, _result, post) => {
    const current = await getRun(tx, run.id);
    if (current === null) throw new Error(`sendStep: run ${run.id} missing`);
    if (current.status !== 'active' || current.cursorSeq !== run.cursorSeq) return;
    await advanceStep(tx, {
      run: current,
      hasNextStep: cursor + 1 < definition.steps.length,
      now: deps.clock.now(),
      post,
      log: deps.log,
    });
  };
  const handlers: PurposeHandlers = {
    onSuccess: advance,
    onTerminalFailure: async (tx, failure, post) => {
      if (step.type === 'reply_comment' && failure.errorClass === 'expired') {
        await advance(
          tx,
          {
            attempt: null,
            externalId: null,
            recipientId: null,
            alreadyDone: false,
            deliveredUnknown: false,
          },
          post,
        );
        return;
      }
      const current = await getRun(tx, run.id);
      if (current === null) throw new Error(`sendStep: run ${run.id} missing`);
      if (current.status !== 'active' || current.cursorSeq !== run.cursorSeq) return;
      const ended = await endRun(tx, {
        id: run.id,
        expectedVersion: current.version,
        status: 'failed',
        endReason: failure.errorClass === 'window_closed' ? 'window_closed' : 'send_failed',
        now: deps.clock.now(),
      });
      if (ended !== null)
        post.add(() => deps.log.error({ runId: run.id, reason: ended.endReason }, 'run failed'));
    },
  };
  await sendWithReconcile(
    deps,
    {
      job,
      signal,
      purpose: 'step',
      run,
      stepId: step.id,
      cursorSeq: run.cursorSeq,
      channel: channelForStep(definition, cursor),
      text: renderTemplate(step.text, values),
    },
    handlers,
  );
}

async function collect(ctx: StepExecContext): Promise<void> {
  const { deps, job, run, step, definition, cursor } = ctx;
  const lease = { id: job.id, leaseToken: job.leaseToken };
  try {
    const post = await withRestart(deps.db, async (tx) => {
      const current = new PostCommit();
      const now = deps.clock.now();
      if ((await complete(tx, lease, now)) !== 'ok') throw new LeaseLost();
      await openOrQueueWait(tx, {
        run,
        stepId: step.id,
        promptKind: channelForStep(definition, cursor) === 'private_reply' ? 'private_reply' : 'dm',
        now,
        queueCap: deps.config.queueCap,
        post: current,
        log: deps.log,
      });
      return current;
    });
    post.flush();
  } catch (error) {
    if (error instanceof LeaseLost) {
      deps.log.warn({ jobId: job.id }, 'collect input lease lost');
      return;
    }
    if (!(error instanceof RestartTransaction)) throw error;
    const outcome = await withTx(deps.db, (tx) =>
      reschedule(tx, lease, new Date(deps.clock.now().getTime() + DEFER_MS)),
    );
    if (outcome === 'lease_lost')
      deps.log.warn({ jobId: job.id }, 'collect input reschedule lease lost');
    else deps.log.info({ jobId: job.id }, 'collect input deferred after concurrent change');
  }
}

export const ENGINE_EXECUTORS: Record<StepType, StepExecutor> = {
  reply_comment: { execute: sendStep },
  send_message: { execute: sendStep },
  collect_input: { execute: collect },
};
