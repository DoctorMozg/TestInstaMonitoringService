import { z } from 'zod';
import { TEMPLATE_NAME } from './templates.ts';

// ADR-0003: registries are plain maps keyed by step type; this is the definition side, `{ schema, sends }`.
// The executor side lives with the engine, so this module stays free of I/O.

type StepDefinition = { schema: z.ZodType; sends: 'public_reply' | 'dm' | 'none' };

const DURATION_PATTERN = /^[1-9][0-9]*h$/;
const HOUR_MS = 3_600_000;
const MAX_TIMEOUT_MS = 72 * HOUR_MS;

export function durationMs(duration: string): number {
  if (!DURATION_PATTERN.test(duration)) {
    throw new Error(`invalid duration "${duration}": expected <n>h`);
  }
  return Number(duration.slice(0, -1)) * HOUR_MS;
}

const nonEmpty = z.string().min(1);

const replyCommentSchema = z.strictObject({
  id: nonEmpty,
  type: z.literal('reply_comment'),
  text: nonEmpty,
});

const sendMessageSchema = z.strictObject({
  id: nonEmpty,
  type: z.literal('send_message'),
  text: nonEmpty,
});

const collectInputSchema = z.strictObject({
  id: nonEmpty,
  type: z.literal('collect_input'),
  prompt: nonEmpty,
  validator: z.literal('email'),
  // A value saved under a name `{{name}}` cannot reference would be unreachable.
  saveAs: z
    .string()
    .regex(TEMPLATE_NAME)
    // An engine writing values to a plain object would silently drop `__proto__`; rejecting later breaks stored rows.
    .refine((name) => name !== '__proto__', { message: 'saveAs must not be "__proto__"' }),
  retryMessage: nonEmpty,
  maxRetries: z.int().min(0).default(2),
  timeout: z
    .string()
    // abort stops the refine from running on a malformed value, where durationMs would throw out of safeParse.
    .regex(DURATION_PATTERN, { abort: true })
    .refine((value) => durationMs(value) <= MAX_TIMEOUT_MS, {
      message: 'timeout must be at most 72h',
    })
    .default('24h'),
  onTimeout: z.literal('end').default('end'),
  onInvalidExhausted: z.literal('end').default('end'),
});

export const STEP_DEFINITIONS = {
  reply_comment: { schema: replyCommentSchema, sends: 'public_reply' },
  send_message: { schema: sendMessageSchema, sends: 'dm' },
  collect_input: { schema: collectInputSchema, sends: 'dm' },
} as const satisfies Record<string, StepDefinition>;

export type StepType = keyof typeof STEP_DEFINITIONS;

export const STEP_TYPES: readonly StepType[] = Object.keys(STEP_DEFINITIONS) as StepType[];
