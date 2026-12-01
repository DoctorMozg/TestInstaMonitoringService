import type { OnDeadRegistry } from '#jobs/dead';
import { randomUUID } from 'node:crypto';
import type { Logger } from 'pino';
import { z } from 'zod';
import { parseDefinitionForPublish, parseStoredDefinition } from '#automations/definition';
import { postScoped, TRIGGERS, type CommentEvent } from '#automations/triggers';
import { upcast } from '#automations/upcast';
import type { Clock } from '#clock/clock';
import { getSendState } from '#db/accounts';
import { listEnabledWithDefinitions, lockAutomationForShare } from '#db/automations';
import type { Db, Tx } from '#db/connection';
import { resolveAlias } from '#db/contacts';
import { PLATFORMS, type Platform, type RoutingOutcome } from '#db/enums';
import type { InboxEventRecord } from '#db/inbox-events';
import { insertRun } from '#db/runs';
import { enqueue } from '#jobs/enqueue';
import { stepKey } from '#jobs/kinds';
import type { PostCommit } from '#shared/post-commit';
import { RestartTransaction } from '#waits/user-lock';
import { pickWinner } from './winner.ts';

// Same shape as the waits PromotionConfig, declared here so RoutingDeps carries no waits/ type.
export type RoutingConfig = {
  skewMs: number;
  queueCap: number;
  promotion: { quietMs: number; skewMs: number };
};

export type RoutingDeps = {
  db: Db;
  clock: Clock;
  log: Logger;
  config: RoutingConfig;
  hooks: OnDeadRegistry;
};

// Thrown so the dispatcher releases the whole job (ADR-0003); carries ids and Zod paths, never the definition.
// release() stores no message, so the dispatcher must log automationId, versionId and issuePaths on release.
export class ReparseFailure extends Error {
  override name = 'ReparseFailure';
  readonly automationId: string;
  readonly versionId: string;
  readonly issuePaths: string[];

  constructor(p: { automationId: string; versionId: string; issuePaths: string[] }) {
    super(
      `stored definition ${p.versionId} of automation ${p.automationId} failed the strict re-parse`,
    );
    this.automationId = p.automationId;
    this.versionId = p.versionId;
    this.issuePaths = p.issuePaths;
  }
}

type CommentRow = InboxEventRecord & { accountId: string; senderId: string };

// Only the item fields routing needs; ids and times come from the decoded row.
const commentPayloadSchema = z.object({
  item: z.object({
    field: z.literal('comments'),
    value: z.object({
      text: z.string(),
      from: z.object({ self_ig_scoped_id: z.string().optional() }),
      media: z.object({ id: z.string().min(1) }),
      parent_id: z.string().min(1).optional(),
    }),
  }),
});

function validate(event: InboxEventRecord): { row: CommentRow; platform: Platform } {
  if (event.eventKind !== 'comment') {
    throw new RangeError(
      `routeComment: event ${event.id} has eventKind ${event.eventKind}, expected comment`,
    );
  }
  const { accountId, senderId } = event;
  if (accountId === null) {
    throw new RangeError(`routeComment: event ${event.id} has a null accountId`);
  }
  if (senderId === null) {
    throw new RangeError(`routeComment: event ${event.id} has a null senderId`);
  }
  const platform = PLATFORMS.find((p) => p === event.platform);
  if (platform === undefined) {
    throw new RangeError(`routeComment: event ${event.id} has unknown platform ${event.platform}`);
  }
  return { row: { ...event, accountId, senderId }, platform };
}

// Diagnostic only: the publish parser shares the schema and keeps issue paths, which never carry values.
function issuePaths(definition: unknown): string[] {
  const result = parseDefinitionForPublish(definition);
  return result.ok ? [] : result.issues.map((issue) => issue.path.map(String).join('.'));
}

// Every enabled automation must parse, so a broken one fails the comment instead of being skipped.
async function loadAutomations(tx: Tx, accountId: string) {
  const rows = await listEnabledWithDefinitions(tx, accountId);
  return rows.map((automation) => {
    const parsed = parseStoredDefinition(automation.definition);
    if (!parsed.ok) {
      throw new ReparseFailure({
        automationId: automation.id,
        versionId: automation.currentVersionId,
        issuePaths: issuePaths(automation.definition),
      });
    }
    return { ...automation, definition: upcast(parsed.definition) };
  });
}

// Writes only inside tx; the dispatcher marks the row and settles the job.
// May throw RestartTransaction: run it under withRestart with a fresh PostCommit per attempt.
export async function routeComment(
  tx: Tx,
  deps: RoutingDeps,
  event: InboxEventRecord,
  post: PostCommit,
): Promise<RoutingOutcome | null> {
  const { row, platform } = validate(event);
  const { value } = commentPayloadSchema.parse(row.payload).item;
  const { log } = deps;
  const logFields = { inbox_event_id: row.id, account_id: row.accountId };

  if (value.from.self_ig_scoped_id !== undefined) {
    post.add(() => log.debug(logFields, 'self comment dropped'));
    return null;
  }

  const sendState = await getSendState(tx, row.accountId);
  if (sendState !== null && sendState !== 'active') {
    post.add(() =>
      log.info({ ...logFields, send_state: sendState }, 'comment of inactive account'),
    );
    return 'account_inactive';
  }

  const comment: CommentEvent = {
    commentId: row.externalId,
    parentCommentId: value.parent_id ?? null,
    postId: value.media.id,
    fromId: row.senderId,
    text: value.text,
    eventAt: row.eventAt,
  };
  const trigger = TRIGGERS['comment.keyword'];
  const matched = (await loadAutomations(tx, row.accountId))
    .filter((a) => trigger.match(comment, a.definition.trigger))
    .map((a) => ({ ...a, postScoped: postScoped(a.definition.trigger) }));
  const picked = pickWinner(matched);
  if (picked === null) {
    post.add(() => log.debug(logFields, 'comment matched no automation'));
    return 'no_match';
  }
  const { winner, losers } = picked;
  const winnerFields = { ...logFields, automation_id: winner.id };

  // FOR SHARE until commit: a concurrent disable either waits for this run or is seen here.
  const locked = await lockAutomationForShare(tx, winner.id);
  const disabled = locked === null || locked.disabledMode !== null;
  // A publish committed between the match and the lock: the comment was never matched against it.
  if (!disabled && locked.currentVersionId !== winner.currentVersionId) {
    throw new RestartTransaction(
      `routeComment: automation ${winner.id} moved from version ${winner.currentVersionId} to ${locked.currentVersionId} while locking`,
    );
  }
  if (losers.length > 0) {
    const shadowed = losers.map((l) => l.id);
    post.add(() =>
      log.info(
        {
          inbox_event_id: row.id,
          winner_automation_id: winner.id,
          shadowed_automation_ids: shadowed,
        },
        'losing automations shadowed',
      ),
    );
  }
  if (disabled) {
    post.add(() => log.info(winnerFields, 'winner disabled, no run'));
    return 'disabled';
  }

  const contactIgsid =
    (await resolveAlias(tx, {
      platform,
      accountId: row.accountId,
      commentAuthorId: comment.fromId,
    })) ?? comment.fromId;
  const now = deps.clock.now();
  const run = await insertRun(tx, {
    id: randomUUID(),
    automationId: locked.id,
    // Both ids from the FOR SHARE read, so the composite FK and the pinned version agree.
    automationVersionId: locked.currentVersionId,
    platform,
    accountId: row.accountId,
    triggerCommentId: comment.commentId,
    triggerParentCommentId: comment.parentCommentId,
    postId: comment.postId,
    contactIgsid,
    triggerAuthorId: comment.fromId,
    triggerCommentAt: comment.eventAt,
    triggerKey: trigger.triggerKey(comment),
    onceKey: trigger.onceKey(comment, locked.id),
    now,
  });
  // No fall-through: a once_key or trigger_key conflict ends the comment (ADR-0003).
  if (run === null) {
    post.add(() => log.info(winnerFields, 'run deduped'));
    return 'deduped';
  }

  const enqueued = await enqueue(tx, {
    kind: 'execute_step',
    body: { runId: run.id, cursorSeq: 0 },
    dedupeKey: stepKey(run.id, 0),
    accountId: row.accountId,
    runAt: now,
    now,
    envelope: { runId: run.id, accountId: row.accountId },
  });
  if (enqueued.status !== 'enqueued') {
    throw new Error(`routeComment: first execute_step of new run ${run.id} was already enqueued`);
  }
  post.add(() => log.info({ ...winnerFields, run_id: run.id }, 'run started'));
  return 'started';
}
