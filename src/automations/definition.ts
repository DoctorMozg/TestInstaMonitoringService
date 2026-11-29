import { z } from 'zod';
import { STEP_DEFINITIONS } from './steps.ts';

// ADR-0003 strict v1 schema. Defaults are filled at publish and stored in the version (ADR-0007 row 11).

export { durationMs } from './steps.ts';

const nonEmptyStrings = z.array(z.string().min(1)).min(1);

const triggerSchema = z.strictObject({
  type: z.literal('comment.keyword'),
  posts: z.union([z.literal('all'), nonEmptyStrings]),
  keywords: nonEmptyStrings,
  match: z.literal('word').default('word'),
});

const stepSchema = z.discriminatedUnion('type', [
  STEP_DEFINITIONS.reply_comment.schema,
  STEP_DEFINITIONS.send_message.schema,
  STEP_DEFINITIONS.collect_input.schema,
]);

const stepsSchema = z
  .array(stepSchema)
  .min(1)
  .superRefine((steps, ctx) => {
    const seen = new Set<string>();
    for (const [index, step] of steps.entries()) {
      if (seen.has(step.id)) {
        ctx.addIssue({
          code: 'custom',
          message: `duplicate step id "${step.id}"`,
          path: [index, 'id'],
        });
      }
      seen.add(step.id);
    }
  });

const definitionSchema = z.strictObject({
  schemaVersion: z.literal(1),
  trigger: triggerSchema,
  steps: stepsSchema,
});

export type DefinitionV1 = z.output<typeof definitionSchema>;
export type StepV1 = DefinitionV1['steps'][number];

type StoredParseResult = { ok: true; definition: DefinitionV1 } | { ok: false; error: string };
type PublishParseResult =
  | { ok: true; definition: DefinitionV1 }
  | { ok: false; error: string; issues: { path: PropertyKey[]; message: string }[] };

// Customer input failing validation is an expected outcome, so this returns a result instead of throwing.
// Structured issues let publish report the failing step by path (ADR-0003); messages carry no received values.
export function parseDefinitionForPublish(input: unknown): PublishParseResult {
  const result = definitionSchema.safeParse(input);
  if (result.success) return { ok: true, definition: result.data };
  return {
    ok: false,
    error: z.prettifyError(result.error),
    issues: result.error.issues.map(({ path, message }) => ({ path, message })),
  };
}

// Same schema on purpose: missing defaults are filled on load too, which is safe because only publish
// writes rows and ADR-0003's append-only rule makes a later default reproduce the old behaviour.
export function parseStoredDefinition(json: unknown): StoredParseResult {
  const result = definitionSchema.safeParse(json);
  if (result.success) return { ok: true, definition: result.data };
  return { ok: false, error: z.prettifyError(result.error) };
}
