import { z } from 'zod';
import type { DefinitionV1 } from './definition.ts';
import { matchesKeyword } from './keyword-matcher.ts';

// ADR-0003 trigger registry; the trigger schema lives here the way step schemas live in steps.ts.

export type CommentEvent = {
  commentId: string;
  parentCommentId: string | null;
  postId: string;
  fromId: string;
  text: string;
  eventAt: Date;
};

export type CommentTrigger = DefinitionV1['trigger'];
type TriggerEntry = {
  schema: z.ZodType;
  match: (event: CommentEvent, trigger: CommentTrigger) => boolean;
  triggerKey: (event: CommentEvent) => string;
  onceKey?: (event: CommentEvent, automationId: string) => string;
};

// Duplicates definition.ts' private triggerSchema. `satisfies` only checks that its output is
// assignable to the definition's trigger type (one direction); fixture parity tests cover the rest.
const nonEmptyStrings = z.array(z.string().min(1)).min(1);
const commentKeywordSchema = z.strictObject({
  type: z.literal('comment.keyword'),
  posts: z.union([z.literal('all'), nonEmptyStrings]),
  keywords: nonEmptyStrings,
  match: z.literal('word').default('word'),
}) satisfies z.ZodType<CommentTrigger>;

// A blank segment would make every such comment share one dedupe key.
function requireId(field: string, value: string): string {
  if (value === '') throw new Error(`${field} must not be empty`);
  return value;
}

export const TRIGGERS = {
  'comment.keyword': {
    schema: commentKeywordSchema,
    match: (event: CommentEvent, trigger: CommentTrigger): boolean =>
      (trigger.posts === 'all' || trigger.posts.includes(event.postId)) &&
      trigger.keywords.some((keyword) => matchesKeyword(event.text, keyword)),
    triggerKey: (event: CommentEvent): string =>
      `ig:comment:${requireId('commentId', event.commentId)}`,
    // Keyed on from.id, because the messaging id can be rebound (ADR-0003).
    onceKey: (event: CommentEvent, automationId: string): string =>
      `${requireId('automationId', automationId)}:ig:${requireId('postId', event.postId)}:${requireId('fromId', event.fromId)}`,
  },
} as const satisfies Record<CommentTrigger['type'], TriggerEntry>;

// Routing uses this for "the most specific scope wins".
export function postScoped(trigger: CommentTrigger): boolean {
  return trigger.posts !== 'all';
}
