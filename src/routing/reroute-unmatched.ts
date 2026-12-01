import { VALIDATORS } from '#automations/validators';
import { isCancellationPending } from '#db/cancellation-intents';
import { pgErrorCode, sqlOf, type Tx } from '#db/connection';
import { getInboxEvent, listUnmatchedFromSender, markRouted } from '#db/inbox-events';
import { getRun } from '#db/runs';
import { earliestAttemptStart } from '#db/step-executions';
import type { PostCommit } from '#shared/post-commit';
import { lockWaitKey } from '#waits/user-lock';
import type { RoutingDeps } from './comment-routing.ts';
import { answerWait, loadWaitContext, messageText, rejectWait } from './dm-routing.ts';

export class ReplayRowContended extends Error {
  readonly code = '55P03';
  constructor(cause: unknown) {
    super('replay inbox row is locked', { cause });
    this.name = 'ReplayRowContended';
  }
}

export async function rerouteUnmatched(
  tx: Tx,
  deps: RoutingDeps,
  waitId: string,
  post: PostCommit,
): Promise<void> {
  const wait = await lockWaitKey(tx, waitId);
  if (wait === null || wait.status !== 'open') return;
  const run = await getRun(tx, wait.runId);
  if (run === null) throw new Error(`rerouteUnmatched: missing run ${wait.runId}`);
  if (
    await isCancellationPending(tx, {
      automationId: run.automationId,
      versionId: run.automationVersionId,
      createdAt: run.createdAt,
    })
  )
    return;
  const earliest = await earliestAttemptStart(tx, { runId: run.id, cursorSeq: run.cursorSeq });
  if (earliest === null) return;
  const rows = await listUnmatchedFromSender(tx, {
    platform: wait.platform,
    accountId: wait.accountId,
    senderId: wait.contactIgsid,
    eventAtFrom: new Date(earliest.getTime() - deps.config.skewMs),
  });
  if (rows.length === 0) return;
  const context = await loadWaitContext(tx, wait);
  const invalid: string[] = [];
  for (const candidate of rows) {
    // Retention locks batches in a different order; fail rather than deadlock and retry the job.
    try {
      await sqlOf(tx)
        .selectFrom('inbox_events')
        .select('id')
        .where('id', '=', candidate.id)
        .forUpdate()
        .noWait()
        .executeTakeFirst();
    } catch (err) {
      if (pgErrorCode(err) === '55P03') throw new ReplayRowContended(err);
      throw err;
    }
    const row = await getInboxEvent(tx, candidate.id);
    if (row === null || row.routingOutcome !== 'unmatched' || row.redactedAt !== null) continue;
    const text = messageText(row);
    if (text === undefined) {
      await markRouted(tx, { id: row.id, outcome: null, now: deps.clock.now() });
      continue;
    }
    const result = VALIDATORS[context.step.validator].validate(text);
    if (result.ok) {
      await answerWait(tx, deps, wait, context, result.value, post);
      for (const id of invalid)
        await markRouted(tx, { id, outcome: 'invalid', now: deps.clock.now() });
      await markRouted(tx, { id: row.id, outcome: 'answered', now: deps.clock.now() });
      return;
    }
    invalid.push(row.id);
  }
  if (invalid.length === 0 || !(await rejectWait(tx, deps, wait, context, post))) return;
  for (const id of invalid) await markRouted(tx, { id, outcome: 'invalid', now: deps.clock.now() });
}
