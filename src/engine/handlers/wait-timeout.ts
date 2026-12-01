import { z } from 'zod';
import { withTx } from '#db/connection';
import { heartbeat } from '#jobs/heartbeat';
import { complete, reschedule } from '#jobs/results';
import type { JobHandler } from '#jobs/runner';
import { PostCommit } from '#shared/post-commit';
import { closeWait } from '#waits/closer';
import { lockWaitKey, RestartTransaction, withRestart } from '#waits/user-lock';
import type { SendDeps } from '../send.ts';

class LeaseLost extends Error {}
const schema = z.object({ waitId: z.string().min(1) });
export function createWaitTimeoutHandler(deps: SendDeps): JobHandler {
  return async ({ job, body, signal }) => {
    const { waitId } = schema.parse(body);
    const lease = { id: job.id, leaseToken: job.leaseToken };
    try {
      const post = await withRestart(deps.db, async (tx) => {
        const current = new PostCommit();
        if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
          throw new LeaseLost();
        const wait = await lockWaitKey(tx, waitId);
        if (wait === null) throw new Error(`wait_timeout: wait ${waitId} missing`);
        if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
          throw new LeaseLost();
        if (wait.status === 'open')
          await closeWait(tx, {
            waitId,
            to: 'timed_out',
            endReason: 'timed_out',
            runEffect: { kind: 'end' },
            now: deps.clock.now(),
            clock: deps.clock,
            promotion: deps.config.promotion,
            post: current,
            log: deps.log,
          });
        if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
          throw new LeaseLost();
        if ((await complete(tx, lease, deps.clock.now())) !== 'ok') throw new LeaseLost();
        return current;
      });
      post.flush();
    } catch (error) {
      if (error instanceof LeaseLost) {
        deps.log.warn({ jobId: job.id }, 'wait timeout lease lost');
        return;
      }
      if (!(error instanceof RestartTransaction)) throw error;
      const outcome = await withTx(deps.db, (tx) =>
        reschedule(tx, lease, new Date(deps.clock.now().getTime() + 5000)),
      );
      if (outcome === 'lease_lost')
        deps.log.warn({ jobId: job.id }, 'wait timeout reschedule lease lost');
      else deps.log.info({ jobId: job.id }, 'wait timeout deferred after concurrent change');
    }
  };
}
