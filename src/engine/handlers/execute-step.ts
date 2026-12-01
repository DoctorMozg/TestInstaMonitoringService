import { z } from 'zod';
import { parseStoredDefinition } from '#automations/definition';
import { upcast } from '#automations/upcast';
import { getVersionById } from '#db/automations';
import { withTx } from '#db/connection';
import { getRun } from '#db/runs';
import { complete, release } from '#jobs/results';
import type { JobHandler } from '#jobs/runner';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { ENGINE_EXECUTORS } from '../executors/index.ts';
import type { SendDeps } from '../send.ts';

const bodySchema = z.object({
  runId: z.string().min(1),
  cursorSeq: z.number().int().nonnegative(),
});
export function createExecuteStepHandler(deps: SendDeps): JobHandler {
  return async ({ job, body, signal }) => {
    const parsed = bodySchema.parse(body);
    const lease = { id: job.id, leaseToken: job.leaseToken };
    const run = await withTx(deps.db, (tx) => getRun(tx, parsed.runId));
    if (run === null) throw new Error(`execute_step: run ${parsed.runId} missing`);
    if (run.status !== 'active' || run.cursorSeq !== parsed.cursorSeq) {
      const result = await withTx(deps.db, (tx) => complete(tx, lease, deps.clock.now()));
      if (result === 'lease_lost') deps.log.warn({ jobId: job.id }, 'step no-op lease lost');
      return;
    }
    const version = await withTx(deps.db, (tx) => getVersionById(tx, run.automationVersionId));
    if (version === null)
      throw new Error(`execute_step: version ${run.automationVersionId} missing`);
    const result = parseStoredDefinition(version.definition);
    if (!result.ok) {
      const post = new PostCommit();
      const released = await withTx(deps.db, (tx) =>
        release(tx, lease, { now: deps.clock.now(), post }),
      );
      if (released.result === 'lease_lost') {
        post.discard();
        deps.log.warn({ jobId: job.id }, 'definition release lease lost');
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
      return;
    }
    const definition = upcast(result.definition);
    const step = definition.steps[run.cursor];
    if (step === undefined)
      throw new Error(`execute_step: cursor ${run.cursor} outside definition for run ${run.id}`);
    await ENGINE_EXECUTORS[step.type].execute({
      deps,
      job,
      signal,
      run,
      definition,
      step,
      cursor: run.cursor,
    });
  };
}
