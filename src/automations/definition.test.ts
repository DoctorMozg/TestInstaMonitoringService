import { describe, expect, it } from 'vitest';
import type { DefinitionV1, StepV1 } from './definition.ts';
import { durationMs, parseDefinitionForPublish, parseStoredDefinition } from './definition.ts';
import type { StepType } from './steps.ts';
import { STEP_DEFINITIONS, STEP_TYPES } from './steps.ts';
import { rawStepTypeAt, upcast } from './upcast.ts';
import { VALIDATORS } from './validators.ts';

const ADR_0003_ZOD_PASS =
  'ADR-0003: "Publish rejects unknown step types, duplicate ids, missing fields, and `collect_input.timeout` above 72 h (Zod pass)"';
const ADR_0003_FAILING_STEP =
  'ADR-0003: "A rejected definition returns the failing pass and step id"';
const ADR_0003_STRICT =
  'ADR-0003: "a field an old worker does not know fails the parse instead of being stripped"';
const ADR_0007_ROW_11 =
  'ADR-0007 row 11: "Defaults are filled in at publish time and stored in the version"';
const ADR_0003_REGISTRY =
  'ADR-0003: "`reply_comment` sends `public_reply`; `send_message` and the prompt of `collect_input` send `dm`"';
const ADR_0003_DURATIONS =
  'ADR-0003: "durations like `"24h"` (`collect_input.timeout` at most `"72h"`)"';
const ADR_0007_ROW_13 =
  'ADR-0007 row 13: "The `email` validator trims, lowercases the domain, and checks syntax with Zod\'s email check"';
const ADR_0003_UPCAST = 'ADR-0003: "v1 rows are upcast on read by a pure function"';
const DESIGN_0001_RAW_TYPE =
  'Design 0001: "Every later `schemaVersion` keeps `steps[].type` at the same path"';

const ACK: Extract<StepV1, { type: 'reply_comment' }> = {
  id: 'ack',
  type: 'reply_comment',
  text: 'Sent you a DM!',
};
const ASK: Extract<StepV1, { type: 'collect_input' }> = {
  id: 'ask',
  type: 'collect_input',
  prompt: "What's your email?",
  validator: 'email',
  saveAs: 'email',
  retryMessage: "That doesn't look like an email, try again?",
  maxRetries: 2,
  timeout: '24h',
  onInvalidExhausted: 'end',
  onTimeout: 'end',
};
const LINK: Extract<StepV1, { type: 'send_message' }> = {
  id: 'link',
  type: 'send_message',
  text: 'Here you go: https://example.com ({{email}})',
};

const REFERENCE: DefinitionV1 = {
  schemaVersion: 1,
  trigger: { type: 'comment.keyword', posts: 'all', keywords: ['pricing'], match: 'word' },
  steps: [ACK, ASK, LINK],
};

const REFERENCE_WITHOUT_DEFAULTS = {
  schemaVersion: 1,
  trigger: { type: 'comment.keyword', posts: 'all', keywords: ['pricing'] },
  steps: [
    ACK,
    {
      id: 'ask',
      type: 'collect_input',
      prompt: "What's your email?",
      validator: 'email',
      saveAs: 'email',
      retryMessage: "That doesn't look like an email, try again?",
    },
    LINK,
  ],
};

// Keyed by StepType so a new registry entry fails to compile until it has a fixture here.
const MINIMAL_STEPS: Record<StepType, unknown> = {
  reply_comment: { id: 'r', type: 'reply_comment', text: 'hi' },
  send_message: { id: 's', type: 'send_message', text: 'hi' },
  collect_input: {
    id: 'c',
    type: 'collect_input',
    prompt: 'Email?',
    validator: 'email',
    saveAs: 'email',
    retryMessage: 'Again?',
  },
};

type ParseResult = ReturnType<typeof parseDefinitionForPublish>;

function definitionOf(result: ParseResult): DefinitionV1 {
  if (!result.ok) throw new Error(result.error);
  return result.definition;
}

function errorOf(result: ParseResult | ReturnType<typeof parseStoredDefinition>): string {
  if (result.ok) throw new Error('expected the definition to be rejected');
  return result.error;
}

function rejectionOf(input: unknown): string {
  return errorOf(parseDefinitionForPublish(input));
}

function publishIssuesOf(input: unknown): { path: PropertyKey[]; message: string }[] {
  const result = parseDefinitionForPublish(input);
  if (result.ok) throw new Error('expected the definition to be rejected');
  return result.issues;
}

function withSteps(steps: unknown[]): Record<string, unknown> {
  return { ...REFERENCE, steps };
}

function withAskField(patch: Record<string, unknown>): Record<string, unknown> {
  return withSteps([ACK, { ...ASK, ...patch }, LINK]);
}

function withTrigger(patch: Record<string, unknown>): Record<string, unknown> {
  return { ...REFERENCE, trigger: { ...REFERENCE.trigger, ...patch } };
}

describe(`${ADR_0007_ROW_11}: parseDefinitionForPublish`, () => {
  it('the reference definition parses to itself', () => {
    expect(parseDefinitionForPublish(REFERENCE)).toEqual({ ok: true, definition: REFERENCE });
  });

  it('omitted defaults are stored: 24h, 2 retries, end, end, word', () => {
    expect(definitionOf(parseDefinitionForPublish(REFERENCE_WITHOUT_DEFAULTS))).toEqual(REFERENCE);
  });
});

describe(`${ADR_0003_ZOD_PASS}: parseDefinitionForPublish`, () => {
  it('rejects an unknown step type', () => {
    const unknownType = withSteps([ACK, { id: 'x', type: 'send_email', text: 'hi' }]);
    expect(rejectionOf(unknownType)).toContain('Invalid discriminator');
  });

  it('rejects duplicate step ids', () => {
    expect(rejectionOf(withSteps([ACK, ASK, { ...LINK, id: 'ack' }]))).toContain(
      'duplicate step id "ack"',
    );
  });

  it('rejects a missing field', () => {
    const askWithoutPrompt = Object.fromEntries(
      Object.entries(ASK).filter(([key]) => key !== 'prompt'),
    );
    const withoutTrigger = Object.fromEntries(
      Object.entries(REFERENCE).filter(([key]) => key !== 'trigger'),
    );
    expect(rejectionOf(withSteps([ACK, askWithoutPrompt, LINK]))).toContain('prompt');
    expect(rejectionOf(withoutTrigger)).toContain('trigger');
  });

  it('rejects timeout above 72h', () => {
    expect(rejectionOf(withAskField({ timeout: '73h' }))).toContain('at most 72h');
    expect(parseDefinitionForPublish(withAskField({ timeout: '72h' })).ok).toBe(true);
  });

  it('rejects malformed durations', () => {
    for (const timeout of ['0h', '1d', '24H', '01h', 'h']) {
      expect(rejectionOf(withAskField({ timeout }))).toContain('timeout');
    }
  });

  it('rejects empty lists and empty strings in posts and keywords', () => {
    expect(rejectionOf(withSteps([]))).toContain('steps');
    expect(rejectionOf(withTrigger({ keywords: [] }))).toContain('keywords');
    expect(rejectionOf(withTrigger({ posts: [] }))).toContain('posts');
    expect(rejectionOf(withTrigger({ posts: [''] }))).toContain('posts');
    expect(rejectionOf(withTrigger({ keywords: [''] }))).toContain('keywords');
    expect(parseDefinitionForPublish(withTrigger({ posts: ['p1'] })).ok).toBe(true);
  });

  it('onTimeout and onInvalidExhausted accept only end', () => {
    expect(rejectionOf(withAskField({ onTimeout: 'retry' }))).toContain('onTimeout');
    expect(rejectionOf(withAskField({ onInvalidExhausted: 'retry' }))).toContain(
      'onInvalidExhausted',
    );
  });

  it('rejects maxRetries below 0 or not an integer', () => {
    expect(rejectionOf(withAskField({ maxRetries: -1 }))).toContain('maxRetries');
    expect(rejectionOf(withAskField({ maxRetries: 1.5 }))).toContain('maxRetries');
    expect(parseDefinitionForPublish(withAskField({ maxRetries: 0 })).ok).toBe(true);
  });

  it('rejects values outside the closed literals', () => {
    expect(rejectionOf(withAskField({ validator: 'phone' }))).toContain('validator');
    expect(rejectionOf(withTrigger({ match: 'substring' }))).toContain('match');
    expect(rejectionOf(withTrigger({ type: 'dm.keyword' }))).toContain('type');
  });

  it('rejects a saveAs that is not a template name', () => {
    expect(rejectionOf(withAskField({ saveAs: 'my-email' }))).toContain('saveAs');
  });

  it('rejects saveAs "__proto__"', () => {
    expect(rejectionOf(withAskField({ saveAs: '__proto__' }))).toContain('saveAs');
  });

  it('rejects schemaVersion 2 and non-object input without throwing', () => {
    expect(rejectionOf({ ...REFERENCE, schemaVersion: 2 })).toContain('schemaVersion');
    expect(rejectionOf(null)).toContain('');
    expect(rejectionOf('x')).toContain('');
  });
});

describe(`${ADR_0003_FAILING_STEP}: parseDefinitionForPublish issues`, () => {
  it('a duplicate step id is reported at steps[1].id', () => {
    expect(publishIssuesOf(withSteps([ACK, { ...LINK, id: 'ack' }]))).toContainEqual({
      path: ['steps', 1, 'id'],
      message: 'duplicate step id "ack"',
    });
  });

  it('an unknown field on a step is reported at that step index', () => {
    expect(publishIssuesOf(withSteps([ACK, ASK, { ...LINK, foo: 1 }]))).toContainEqual({
      path: ['steps', 2],
      message: 'Unrecognized key: "foo"',
    });
  });
});

describe(`${ADR_0003_STRICT}: parseDefinitionForPublish`, () => {
  it('rejects an unknown field on the definition, trigger and step', () => {
    expect(rejectionOf({ ...REFERENCE, foo: 1 })).toContain('foo');
    expect(rejectionOf(withTrigger({ foo: 1 }))).toContain('foo');
    // The step case proves strict members stay strict inside the discriminated union.
    expect(rejectionOf(withAskField({ foo: 1 }))).toContain('foo');
  });
});

describe(`${ADR_0003_STRICT}: parseStoredDefinition`, () => {
  it('a published definition round-trips', () => {
    const stored = definitionOf(parseDefinitionForPublish(REFERENCE_WITHOUT_DEFAULTS));
    const fromJsonb: unknown = JSON.parse(JSON.stringify(stored));
    expect(parseStoredDefinition(fromJsonb)).toEqual({ ok: true, definition: stored });
  });

  it('an unknown extra field fails the re-parse', () => {
    const withNote = withSteps([{ ...ACK, note: 'x' }, ASK, LINK]);
    expect(errorOf(parseStoredDefinition(withNote))).toContain('note');
    expect(() => parseStoredDefinition(withNote)).not.toThrow();
    expect(errorOf(parseStoredDefinition(null))).toContain('');
  });
});

describe(`${ADR_0003_REGISTRY}: STEP_DEFINITIONS`, () => {
  it('sends per step type', () => {
    expect(
      Object.fromEntries(STEP_TYPES.map((type) => [type, STEP_DEFINITIONS[type].sends])),
    ).toEqual({ reply_comment: 'public_reply', send_message: 'dm', collect_input: 'dm' });
  });

  it('STEP_TYPES are the registry keys', () => {
    expect([...STEP_TYPES].sort()).toEqual(Object.keys(STEP_DEFINITIONS).sort());
    expect([...STEP_TYPES].sort()).toEqual(['collect_input', 'reply_comment', 'send_message']);
  });

  it('the definition union accepts exactly the registry types', () => {
    for (const type of STEP_TYPES) {
      expect(STEP_DEFINITIONS[type].schema.safeParse(MINIMAL_STEPS[type]).success).toBe(true);
      expect(parseDefinitionForPublish(withSteps([MINIMAL_STEPS[type]])).ok).toBe(true);
    }
    expect(rejectionOf(withSteps([{ id: 'x', type: 'tag_user', text: 'hi' }]))).toContain(
      'Invalid discriminator',
    );
  });
});

describe(`${ADR_0003_DURATIONS}: durationMs`, () => {
  it('converts hours to milliseconds', () => {
    expect(durationMs('24h')).toBe(86_400_000);
    expect(durationMs('1h')).toBe(3_600_000);
    expect(durationMs('72h')).toBe(259_200_000);
  });

  it('throws on another format, naming the value', () => {
    expect(() => durationMs('1d')).toThrow(/"1d"/);
    expect(() => durationMs('')).toThrow(/invalid duration ""/);
    expect(() => durationMs('0h')).toThrow(/"0h"/);
  });
});

describe(`${ADR_0007_ROW_13}: VALIDATORS.email`, () => {
  it('trims and lowercases only the domain', () => {
    expect(VALIDATORS.email.validate('  Alice.Smith@Example.COM \n')).toEqual({
      ok: true,
      value: 'Alice.Smith@example.com',
    });
  });

  it('rejects malformed input', () => {
    const malformed = ['not-an-email', 'a@b', '', 'a b@example.com', '@example.com'];
    // toEqual on `{ ok: false }` also proves no reason or value leaks into the result.
    expect(malformed.map((raw) => VALIDATORS.email.validate(raw))).toEqual(
      malformed.map(() => ({ ok: false })),
    );
  });

  it('the collect_input validator names exist in VALIDATORS', () => {
    expect(Object.hasOwn(VALIDATORS, ASK.validator)).toBe(true);
  });
});

describe(`${ADR_0003_UPCAST}: upcast`, () => {
  it('v1 is the identity', () => {
    const definition = definitionOf(parseDefinitionForPublish(REFERENCE));
    expect(upcast(definition)).toBe(definition);
  });
});

describe(`${DESIGN_0001_RAW_TYPE}: rawStepTypeAt`, () => {
  it('reads steps[cursor].type without parsing', () => {
    expect(rawStepTypeAt(REFERENCE, 1)).toBe('collect_input');
    expect(rawStepTypeAt({ schemaVersion: 9, steps: [{ type: 'future_step', extra: 1 }] }, 0)).toBe(
      'future_step',
    );
  });

  it('returns null for anything else', () => {
    const cases: [unknown, number][] = [
      [null, 0],
      ['x', 0],
      [{}, 0],
      [{ steps: 'x' }, 0],
      [REFERENCE, 3],
      [REFERENCE, -1],
      [REFERENCE, 0.5],
      [{ steps: [null] }, 0],
      [{ steps: [{}] }, 0],
      [{ steps: [{ type: 7 }] }, 0],
    ];
    expect(cases.map(([definition, cursor]) => rawStepTypeAt(definition, cursor))).toEqual(
      cases.map(() => null),
    );
  });
});
