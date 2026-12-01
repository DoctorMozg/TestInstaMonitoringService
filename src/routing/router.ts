import { z } from 'zod';
import { withTx, type Tx } from '#db/connection';
import { getInboxEvent, markRouted } from '#db/inbox-events';
import { complete, release, reschedule } from '#jobs/results';
import type { JobContext, JobHandler } from '#jobs/runner';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { withRestart } from '#waits/user-lock';
import { ReparseFailure, routeComment, type RoutingDeps } from './comment-routing.ts';
import { routeDm } from './dm-routing.ts';
import { storeEcho } from './echoes.ts';
import { ReplayRowContended, rerouteUnmatched } from './reroute-unmatched.ts';

const REPLAY_CONTENTION_DELAY_MS = 5_000;
const inboxBody = z.object({ inboxEventId: z.string().min(1) });
const rerouteBody = z.object({ waitId: z.string().min(1), aliasId: z.string().min(1) });
class LeaseLost extends Error {
  override name = 'LeaseLost';
}

type Route = (tx: Tx, post: PostCommit) => Promise<void>;
async function execute(deps: RoutingDeps, ctx: JobContext, route: Route): Promise<void> {
  const lease = { id: ctx.job.id, leaseToken: ctx.job.leaseToken };
  try {
    const post = await withRestart(deps.db, async (tx) => {
      const current = new PostCommit();
      if ((await complete(tx, lease, deps.clock.now())) === 'lease_lost') throw new LeaseLost();
      await route(tx, current);
      return current;
    });
    post.flush();
  } catch (err) {
    if (err instanceof LeaseLost) {
      deps.log.warn({ job_id: ctx.job.id, job_kind: ctx.job.kind }, 'routing job lease lost');
      return;
    }
    if (err instanceof ReplayRowContended && ctx.job.kind === 'reroute_unmatched') {
      const runAt = new Date(deps.clock.now().getTime() + REPLAY_CONTENTION_DELAY_MS);
      const result = await withTx(deps.db, (tx) => reschedule(tx, lease, runAt));
      if (result === 'lease_lost') {
        deps.log.warn(
          { job_id: ctx.job.id, job_kind: ctx.job.kind },
          'routing reschedule lease lost',
        );
      } else {
        deps.log.info(
          { job_id: ctx.job.id, job_kind: ctx.job.kind },
          'replay deferred for inbox row contention',
        );
      }
      return;
    }
    if (!(err instanceof ReparseFailure)) throw err;
    deps.log.error(
      {
        job_id: ctx.job.id,
        automation_id: err.automationId,
        version_id: err.versionId,
        issue_paths: err.issuePaths,
      },
      'stored definition failed reparse',
    );
    const post = new PostCommit();
    const result = await withTx(deps.db, (tx) =>
      release(tx, lease, { now: deps.clock.now(), post, hooks: deps.hooks }),
    );
    if (result.result === 'lease_lost') {
      post.discard();
      deps.log.warn({ job_id: ctx.job.id, job_kind: ctx.job.kind }, 'routing release lease lost');
      return;
    }
    post.add(() => metrics.definitionReparseFailuresTotal.inc());
    if (result.dead !== undefined) {
      const dead = result.dead;
      post.add(() =>
        deps.log.error(
          {
            job_id: dead.id,
            job_kind: dead.kind,
            dedupe_key: dead.dedupeKey,
            run_id: dead.envelope.runId,
            reason: dead.reason,
          },
          'job dead',
        ),
      );
    }
    post.flush();
  }
}

export function createProcessInboxHandler(deps: RoutingDeps): JobHandler {
  return async (ctx) => {
    const { inboxEventId } = inboxBody.parse(ctx.body);
    await execute(deps, ctx, async (tx, post) => {
      const event = await getInboxEvent(tx, inboxEventId);
      if (event === null) throw new Error(`process_inbox: event ${inboxEventId} missing`);
      let outcome = null;
      if (event.accountId !== null) {
        switch (event.eventKind) {
          case 'comment':
            outcome = await routeComment(tx, deps, event, post);
            break;
          case 'message':
            outcome = await routeDm(tx, deps, event, post);
            break;
          case 'echo':
            await storeEcho(tx, event, { log: deps.log, post });
            break;
          case 'message_edit':
            post.add(() => deps.log.debug({ inbox_event_id: event.id }, 'message edit ignored'));
            break;
          case 'other':
            break;
        }
      }
      await markRouted(tx, { id: event.id, outcome, now: deps.clock.now() });
    });
  };
}

export function createRerouteUnmatchedHandler(deps: RoutingDeps): JobHandler {
  return async (ctx) => {
    const { waitId } = rerouteBody.parse(ctx.body);
    await execute(deps, ctx, (tx, post) => rerouteUnmatched(tx, deps, waitId, post));
  };
}
