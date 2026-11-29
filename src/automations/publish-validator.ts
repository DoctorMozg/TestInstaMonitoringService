import { type DefinitionV1, type StepV1, parseDefinitionForPublish } from './definition.ts';
import { STEP_DEFINITIONS, type StepType } from './steps.ts';
import { TEMPLATE_NAME, templateVars } from './templates.ts';

// ADR-0003 two-pass publish validation: Zod shape first, then the semantic walk over parsed steps.

type SemanticFailure = { ok: false; pass: 'semantic'; stepId: string; message: string };
type PublishValidation =
  | { ok: true; definition: DefinitionV1 }
  | { ok: false; pass: 'shape' | 'semantic'; stepId: string | null; message: string };

type MessagingState = 'no_dm' | 'awaiting_reply' | 'in_window';

// Escapes go first, as in templates.ts, so `\{{` is consumed before a placeholder can start inside it.
const BRACED = /\\\{\{|\{\{([^{}]*)\}\}/g;

// A new step type must declare whether the walk resumes after the user's answer, which opens the window.
const OPENS_WINDOW = {
  reply_comment: false,
  send_message: false,
  collect_input: true,
} as const satisfies Record<StepType, boolean>;

export function validateForPublish(input: unknown): PublishValidation {
  const parsed = parseDefinitionForPublish(input);
  if (!parsed.ok) {
    return {
      ok: false,
      pass: 'shape',
      stepId: failingStepId(input, parsed.issues),
      message: parsed.error,
    };
  }
  return semanticFailure(parsed.definition) ?? { ok: true, definition: parsed.definition };
}

// A step id is the actionable pointer; the message still lists every issue.
function failingStepId(input: unknown, issues: { path: PropertyKey[] }[]): string | null {
  const issue = issues.find(({ path }) => path[0] === 'steps' && typeof path[1] === 'number');
  const index = issue?.path[1];
  if (typeof index !== 'number') return null;
  if (typeof input !== 'object' || input === null || !('steps' in input)) return null;
  const { steps } = input;
  if (!Array.isArray(steps)) return null;
  const step: unknown = steps[index];
  if (typeof step !== 'object' || step === null || !('id' in step)) return null;
  return typeof step.id === 'string' && step.id !== '' ? step.id : null;
}

// null rejects the step: after a DM that is not a collect, Meta allows no further DM until the user answers.
function nextState(state: MessagingState, step: StepV1): MessagingState | null {
  if (STEP_DEFINITIONS[step.type].sends !== 'dm') return state;
  if (state === 'awaiting_reply') return null;
  if (OPENS_WINDOW[step.type]) return 'in_window';
  return state === 'no_dm' ? 'awaiting_reply' : 'in_window';
}

function textFields(step: StepV1): [field: string, text: string][] {
  switch (step.type) {
    case 'reply_comment':
    case 'send_message':
      return [['text', step.text]];
    case 'collect_input':
      return [
        ['prompt', step.prompt],
        ['retryMessage', step.retryMessage],
      ];
  }
}

// Any `{{` left after removing escapes and valid placeholders would render literally, which is a typo.
// The space replacement keeps a removal from joining two `{` into a new `{{`.
function hasMalformedPlaceholder(text: string): boolean {
  return text
    .replace(BRACED, (token, name: string | undefined) =>
      name === undefined || TEMPLATE_NAME.test(name) ? ' ' : token,
    )
    .includes('{{');
}

function semanticFailure(definition: DefinitionV1): SemanticFailure | null {
  const saved = new Set<string>();
  let state: MessagingState = 'no_dm';
  // v1 has no branching, so this walk from the first step reaches every step (ADR-0003's v1 reachability check).
  for (const step of definition.steps) {
    const fail = (message: string): SemanticFailure => ({
      ok: false,
      pass: 'semantic',
      stepId: step.id,
      message,
    });
    for (const [field, text] of textFields(step)) {
      if (hasMalformedPlaceholder(text)) {
        return fail(
          `step "${step.id}": malformed placeholder in ${field}; write {{name}} (letters, digits, _) or \\{{ for a literal {{`,
        );
      }
      for (const name of templateVars(text)) {
        if (!saved.has(name)) {
          return fail(
            `step "${step.id}": ${field} uses {{${name}}}, which no earlier step saves with saveAs`,
          );
        }
      }
    }
    const next = nextState(state, step);
    if (next === null) {
      return fail(
        `step "${step.id}" sends a DM before the user answered the private reply; Meta allows no second message, so make the first DM a collect_input`,
      );
    }
    state = next;
    // Added after the checks: a collect's own saveAs is not available to its own prompt or retryMessage.
    if (step.type === 'collect_input') saved.add(step.saveAs);
  }
  return null;
}
