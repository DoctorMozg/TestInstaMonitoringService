import { z } from 'zod';
import { resolveAlias } from '#db/contacts';
import { withTx, type Tx } from '#db/connection';
import type { UserKey } from '#db/locks';
import {
  countLiveRunsOfVersion,
  endRun,
  getRun,
  listLiveRunsOfVersion,
  type RunRecord,
} from '#db/runs';
import { listWaitsForRun, type WaitRecord } from '#db/waits';
import { clearCancellationIntent, getCancellationCutoff } from '#db/cancellation-intents';
import { heartbeat } from '#jobs/heartbeat';
import { complete, fail, reschedule } from '#jobs/results';
import type { JobHandler } from '#jobs/runner';
import { PostCommit } from '#shared/post-commit';
import { closeWait } from '#waits/closer';
import { lockAuthorKey, lockWaitKey, RestartTransaction, withRestart } from '#waits/user-lock';
import type { SendDeps } from './send.ts';

const bodySchema = z.object({
  automationVersionId: z.string().min(1),
  requestId: z.string().min(1),
  requestedAt: z.iso.datetime(),
});
const PAGE_SIZE = 100;
class LeaseLost extends Error {}

function sameKey(a: UserKey, b: UserKey): boolean {
  return a.platform === b.platform && a.accountId === b.accountId && a.igsid === b.igsid;
}
function waitKey(wait: WaitRecord): UserKey {
  return { platform: wait.platform, accountId: wait.accountId, igsid: wait.contactIgsid };
}
async function liveWaits(tx: Tx, runId: string): Promise<WaitRecord[]> {
  return (await listWaitsForRun(tx, runId)).filter(
    (wait) => wait.status === 'open' || wait.status === 'queued',
  );
}
async function keyForRun(tx: Tx, run: RunRecord, waits: WaitRecord[]): Promise<UserKey> {
  const first = waits[0];
  if (first !== undefined) return waitKey(first);
  const igsid = await resolveAlias(tx, {
    platform: run.platform,
    accountId: run.accountId,
    commentAuthorId: run.triggerAuthorId,
  });
  return { platform: run.platform, accountId: run.accountId, igsid: igsid ?? run.triggerAuthorId };
}

export function createCancelRunsHandler(deps: SendDeps): JobHandler {
  return async ({ job, body, signal }) => {
    const parsed = bodySchema.parse(body);
    const requestedAt = new Date(parsed.requestedAt);
    const lease = { id: job.id, leaseToken: job.leaseToken };
    const cutoffSeq = await withTx(deps.db, (tx) =>
      getCancellationCutoff(tx, {
        versionId: parsed.automationVersionId,
        requestId: parsed.requestId,
        requestedAt,
      }),
    );
    const query = {
      automationVersionId: parsed.automationVersionId,
      cutoffSeq,
    };
    const page = await withTx(deps.db, (tx) =>
      listLiveRunsOfVersion(tx, { ...query, limit: PAGE_SIZE }),
    );
    const groups = await withTx(deps.db, async (tx) => {
      const byKey = new Map<string, RunRecord[]>();
      for (const run of page) {
        const key = await keyForRun(tx, run, await liveWaits(tx, run.id));
        const encoded = JSON.stringify([key.platform, key.accountId, key.igsid]);
        const group = byKey.get(encoded) ?? [];
        group.push(run);
        byKey.set(encoded, group);
      }
      return [...byKey.values()];
    });
    let cancelled = 0;
    try {
      for (const group of groups) {
        if (cancelled >= PAGE_SIZE) break;
        const anchor = group[0];
        if (anchor === undefined) continue;
        const result = await withRestart(deps.db, async (tx) => {
          const post = new PostCommit();
          if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
            throw new LeaseLost();
          const before = await getRun(tx, anchor.id);
          if (before === null || before.status !== 'active') return { count: 0, post };
          const anchorWaits = await liveWaits(tx, before.id);
          const anchorWait = anchorWaits[0];
          let key: UserKey;
          if (anchorWait === undefined) {
            key = await lockAuthorKey(tx, {
              platform: before.platform,
              accountId: before.accountId,
              fromId: before.triggerAuthorId,
            });
          } else {
            const locked = await lockWaitKey(tx, anchorWait.id);
            if (locked === null) throw new RestartTransaction('cancel_runs: wait disappeared');
            key = waitKey(locked);
          }
          const afterWaits = await liveWaits(tx, before.id);
          if (!sameKey(await keyForRun(tx, before, afterWaits), key))
            throw new RestartTransaction('cancel_runs: run key changed');
          const budget = PAGE_SIZE - cancelled;
          const selected = new Map<string, { run: RunRecord; waits: WaitRecord[] }>();
          for (const candidate of group) {
            if (selected.size >= budget) break;
            if (selected.has(candidate.id)) continue;
            const run = await getRun(tx, candidate.id);
            if (
              run === null ||
              run.status !== 'active' ||
              run.automationVersionId !== parsed.automationVersionId
            )
              continue;
            const waits = await liveWaits(tx, run.id);
            if (!sameKey(await keyForRun(tx, run, waits), key)) continue;
            if (waits.some((wait) => !sameKey(waitKey(wait), key)))
              throw new RestartTransaction('cancel_runs: run has waits on different keys');
            selected.set(run.id, { run, waits });
          }
          const closed: WaitRecord[] = [];
          let count = 0;
          for (const entry of selected.values()) {
            const ended = await endRun(tx, {
              id: entry.run.id,
              expectedVersion: entry.run.version,
              status: 'cancelled',
              endReason: 'cancelled',
              now: deps.clock.now(),
            });
            if (ended !== null) {
              count++;
              closed.push(...entry.waits);
            }
          }
          for (const wait of closed) {
            await closeWait(tx, {
              waitId: wait.id,
              to: 'cancelled',
              endReason: 'cancelled',
              runEffect: { kind: 'end' },
              now: deps.clock.now(),
              clock: deps.clock,
              promotion: deps.config.promotion,
              post,
              log: deps.log,
            });
          }
          if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
            throw new LeaseLost();
          return { count, post };
        });
        result.post.flush();
        cancelled += result.count;
      }
      const post = new PostCommit();
      const result = await withTx(deps.db, async (tx) => {
        if (!(await heartbeat(tx, lease, { clock: deps.clock, leaseMs: 1, signal })))
          throw new LeaseLost();
        const remaining = await countLiveRunsOfVersion(tx, query);
        const now = deps.clock.now();
        if (remaining === 0) {
          const result = await complete(tx, lease, now);
          if (result === 'ok')
            await clearCancellationIntent(tx, {
              versionId: parsed.automationVersionId,
              requestId: parsed.requestId,
              requestedAt,
            });
          return result;
        }
        if (cancelled > 0) return reschedule(tx, lease, now);
        return (
          await fail(
            tx,
            lease,
            { message: 'cancel_runs: pass made no progress' },
            { now, post, hooks: deps.hooks },
          )
        ).result;
      });
      if (result === 'lease_lost') throw new LeaseLost();
      post.flush();
    } catch (error) {
      if (!(error instanceof LeaseLost)) throw error;
      deps.log.warn({ jobId: job.id }, 'cancel runs lease lost');
    }
  };
}
