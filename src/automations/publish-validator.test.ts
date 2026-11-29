import { describe, expect, it } from 'vitest';
import type { DefinitionV1, StepV1 } from './definition.ts';
import { findOverlaps } from './overlap.ts';
import { validateForPublish } from './publish-validator.ts';

const ADR_0003_ZOD_PASS =
  'ADR-0003: "Publish rejects unknown step types, duplicate ids, missing fields, and `collect_input.timeout` above 72 h (Zod pass)"';
const ADR_0003_SEMANTIC_PASS =
  'ADR-0003: "Publish accepts `reply_comment → collect_input → send_message` (the reference flow) and `collect_input → send_message → send_message`; it rejects `send_message → collect_input` and `reply_comment → send_message → send_message`, and a `{{email}}` reference with no earlier `saveAs: "email"` (semantic pass)"';
const ADR_0003_FAILING_STEP =
  'ADR-0003: "A rejected definition returns the failing pass and step id"';
const ADR_0003_TEMPLATE_SYNTAX = 'ADR-0003: "`{{var}}` syntax (a literal `{{` is written `\\{{`)"';
const ADR_0003_OVERLAP =
  'ADR-0003: "Publish compares the new definition with the account\'s other enabled automations and shows an overlap warning (same keyword, overlapping scope, both containing a `dm` step). It does not reject"';

const FULL_WIDTH_PRICING = '\uFF30\uFF32\uFF29\uFF23\uFF29\uFF2E\uFF27'; // full-width "PRICING"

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
const HELLO: Extract<StepV1, { type: 'send_message' }> = {
  id: 'hello',
  type: 'send_message',
  text: 'Hi!',
};
const AGAIN: Extract<StepV1, { type: 'send_message' }> = {
  id: 'again',
  type: 'send_message',
  text: 'One more thing',
};
const NUDGE: Extract<StepV1, { type: 'reply_comment' }> = {
  id: 'nudge',
  type: 'reply_comment',
  text: 'Check your inbox',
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

type Rejection = Extract<ReturnType<typeof validateForPublish>, { ok: false }>;

function rejectionOf(input: unknown): Rejection {
  const result = validateForPublish(input);
  if (result.ok) throw new Error('expected the definition to be rejected');
  return result;
}

function withSteps(steps: unknown[]): Record<string, unknown> {
  return { ...REFERENCE, steps };
}

function without(record: Record<string, unknown>, key: string): Record<string, unknown> {
  return Object.fromEntries(Object.entries(record).filter(([k]) => k !== key));
}

function withTrigger(patch: Partial<DefinitionV1['trigger']>): DefinitionV1 {
  return { ...REFERENCE, trigger: { ...REFERENCE.trigger, ...patch } };
}

describe(`${ADR_0003_ZOD_PASS}: validateForPublish`, () => {
  it('rejects an unknown step type', () => {
    const unknownType = withSteps([ACK, { id: 'x', type: 'send_email', text: 'hi' }]);
    const rejection = rejectionOf(unknownType);
    expect(rejection).toMatchObject({ ok: false, pass: 'shape', stepId: 'x' });
    expect(rejection.message).toContain('steps[1].type');
  });

  it('rejects duplicate step ids', () => {
    const rejection = rejectionOf(withSteps([ACK, ASK, { ...LINK, id: 'ack' }]));
    expect(rejection).toMatchObject({ ok: false, pass: 'shape', stepId: 'ack' });
    expect(rejection.message).toContain('duplicate step id "ack"');
  });

  it('rejects a missing field', () => {
    const rejection = rejectionOf(withSteps([ACK, without(ASK, 'prompt'), LINK]));
    expect(rejection).toMatchObject({ ok: false, pass: 'shape', stepId: 'ask' });
    expect(rejection.message).toContain('prompt');
  });

  it('rejects a missing trigger with no step id', () => {
    expect(rejectionOf(without(REFERENCE, 'trigger'))).toMatchObject({
      ok: false,
      pass: 'shape',
      stepId: null,
    });
  });

  it('rejects timeout above 72h', () => {
    const rejection = rejectionOf(withSteps([ACK, { ...ASK, timeout: '73h' }, LINK]));
    expect(rejection).toMatchObject({ ok: false, pass: 'shape', stepId: 'ask' });
    expect(rejection.message).toContain('at most 72h');
  });

  it('accepts timeout of exactly 72h', () => {
    expect(validateForPublish(withSteps([ACK, { ...ASK, timeout: '72h' }, LINK])).ok).toBe(true);
  });

  it.each([
    { label: 'empty steps', input: withSteps([]) },
    { label: 'schemaVersion 2', input: { ...REFERENCE, schemaVersion: 2 } },
  ])('rejects $label with no step id', ({ input }) => {
    expect(rejectionOf(input)).toMatchObject({ ok: false, pass: 'shape', stepId: null });
  });
});

describe(`${ADR_0003_FAILING_STEP}: validateForPublish`, () => {
  it('a step without an id is reported with stepId null', () => {
    expect(rejectionOf(withSteps([{ type: 'send_message', text: 'hi' }]))).toMatchObject({
      ok: false,
      pass: 'shape',
      stepId: null,
    });
  });

  it.each([
    { label: 'an empty id', id: '' },
    { label: 'a numeric id', id: 5 },
  ])('a step with $label is reported with stepId null', ({ id }) => {
    expect(rejectionOf(withSteps([ACK, { ...HELLO, id }]))).toMatchObject({
      ok: false,
      pass: 'shape',
      stepId: null,
    });
  });

  it('names the step when the trigger also fails', () => {
    const both = {
      ...REFERENCE,
      trigger: { ...REFERENCE.trigger, keywords: [] },
      steps: [{ id: 's', type: 'send_message' }],
    };
    const rejection = rejectionOf(both);
    expect(rejection).toMatchObject({ ok: false, pass: 'shape', stepId: 's' });
    expect(rejection.message).toContain('keywords');
  });

  it.each([null, 'x'])('non-object input %j is a shape rejection, not a throw', (input) => {
    expect(rejectionOf(input)).toMatchObject({ ok: false, pass: 'shape', stepId: null });
  });

  it('a shape failure skips the semantic pass', () => {
    // Also a messaging-walk violation; the shape failure must be the one reported.
    expect(rejectionOf(withSteps([HELLO, { ...ASK, timeout: '73h' }]))).toMatchObject({
      ok: false,
      pass: 'shape',
      stepId: 'ask',
    });
  });
});

describe(`${ADR_0003_SEMANTIC_PASS}: validateForPublish`, () => {
  it('accepts the reference flow with defaults applied', () => {
    expect(validateForPublish(REFERENCE_WITHOUT_DEFAULTS)).toEqual({
      ok: true,
      definition: REFERENCE,
    });
  });

  it('accepts collect_input -> send_message -> send_message', () => {
    expect(validateForPublish(withSteps([ASK, LINK, AGAIN])).ok).toBe(true);
  });

  it('rejects send_message -> collect_input', () => {
    const rejection = rejectionOf(withSteps([HELLO, ASK]));
    expect(rejection).toMatchObject({ ok: false, pass: 'semantic', stepId: 'ask' });
    expect(rejection.message).toContain('before the user answered');
  });

  it('rejects reply_comment -> send_message -> send_message', () => {
    expect(rejectionOf(withSteps([ACK, HELLO, AGAIN]))).toMatchObject({
      ok: false,
      pass: 'semantic',
      stepId: 'again',
    });
  });

  it('rejects {{email}} with no earlier saveAs "email"', () => {
    const rejection = rejectionOf(withSteps([ACK, { ...ASK, saveAs: 'mail' }, LINK]));
    expect(rejection).toMatchObject({ ok: false, pass: 'semantic', stepId: 'link' });
    expect(rejection.message).toContain('{{email}}');
  });

  it('reply_comment text variables are checked', () => {
    const rejection = rejectionOf(withSteps([{ ...ACK, text: 'Thanks {{name}}!' }, ASK, LINK]));
    expect(rejection).toMatchObject({ ok: false, pass: 'semantic', stepId: 'ack' });
    expect(rejection.message).toContain('{{name}}');
  });

  it("a collect_input's own saveAs is not defined for its own prompt", () => {
    expect(rejectionOf(withSteps([{ ...ASK, prompt: 'Is {{email}} right?' }, LINK]))).toMatchObject(
      { ok: false, pass: 'semantic', stepId: 'ask' },
    );
  });

  it('a variable saved only by a later step is undefined', () => {
    expect(rejectionOf(withSteps([{ ...LINK, id: 'early' }, ASK]))).toMatchObject({
      ok: false,
      pass: 'semantic',
      stepId: 'early',
    });
  });

  it('within one step the template check runs before the messaging walk', () => {
    // 'again' is both a second DM before an answer and an undefined variable.
    const rejection = rejectionOf(withSteps([HELLO, { ...AGAIN, text: '{{nope}}' }]));
    expect(rejection).toMatchObject({ ok: false, pass: 'semantic', stepId: 'again' });
    expect(rejection.message).toContain('{{nope}}');
  });

  it('retryMessage variables are checked', () => {
    expect(
      rejectionOf(withSteps([{ ...ASK, retryMessage: '{{name}}, try again?' }, LINK])),
    ).toMatchObject({ ok: false, pass: 'semantic', stepId: 'ask' });
  });

  it('accepts two consecutive collect_input steps', () => {
    const twoCollects = withSteps([
      ASK,
      { ...ASK, id: 'ask2', saveAs: 'work_email' },
      { ...LINK, text: '{{email}} {{work_email}}' },
    ]);
    expect(validateForPublish(twoCollects).ok).toBe(true);
  });

  it('a public reply does not open the window', () => {
    expect(rejectionOf(withSteps([HELLO, NUDGE, AGAIN]))).toMatchObject({
      ok: false,
      pass: 'semantic',
      stepId: 'again',
    });
  });

  it.each([
    { label: 'reply_comment', steps: [ACK] },
    { label: 'send_message', steps: [HELLO] },
    { label: 'reply_comment -> send_message', steps: [ACK, HELLO] },
  ])('short definitions pass: $label', ({ steps }) => {
    expect(validateForPublish(withSteps(steps)).ok).toBe(true);
  });
});

describe(`${ADR_0003_TEMPLATE_SYNTAX}: validateForPublish`, () => {
  it.each(['{{ email }}', '{{e-mail}}', '{{1x}}', 'Hi {{email'])(
    'rejects the malformed placeholder %j',
    (text) => {
      const rejection = rejectionOf(withSteps([ASK, { ...LINK, text }]));
      expect(rejection).toMatchObject({ ok: false, pass: 'semantic', stepId: 'link' });
      expect(rejection.message).toContain('malformed placeholder in text');
    },
  );

  it('a malformed placeholder in a reply_comment names that step', () => {
    const rejection = rejectionOf(withSteps([{ ...ACK, text: 'Thanks {{ name }}!' }, ASK, LINK]));
    expect(rejection).toMatchObject({ ok: false, pass: 'semantic', stepId: 'ack' });
    expect(rejection.message).toContain('malformed placeholder in text');
  });

  it('malformed placeholders in prompt and retryMessage name the collect step', () => {
    const inPrompt = rejectionOf(withSteps([{ ...ASK, prompt: 'Email {{x' }]));
    expect(inPrompt).toMatchObject({ ok: false, pass: 'semantic', stepId: 'ask' });
    expect(inPrompt.message).toContain('malformed placeholder in prompt');
    const inRetry = rejectionOf(withSteps([{ ...ASK, retryMessage: 'Try {{ again' }]));
    expect(inRetry).toMatchObject({ ok: false, pass: 'semantic', stepId: 'ask' });
    expect(inRetry.message).toContain('malformed placeholder in retryMessage');
  });

  it('accepts escaped braces and text that is not a placeholder', () => {
    // renderTemplate prints `\{{` as a literal `{{` and wraps a value in the outer braces.
    expect(
      validateForPublish(withSteps([{ ...HELLO, text: '\\{{email}} is literal, {x} too' }])).ok,
    ).toBe(true);
    expect(validateForPublish(withSteps([ASK, { ...LINK, text: '{{{email}}}' }])).ok).toBe(true);
  });
});

describe(`${ADR_0003_OVERLAP}: findOverlaps`, () => {
  const ACK_ONLY = { ...REFERENCE, steps: [ACK] };

  it('warns on the same keyword, overlapping scope, both with a dm step', () => {
    const others = [
      {
        id: 'a2',
        name: 'Post promo',
        definition: withTrigger({ posts: ['p1'], keywords: ['Pricing'] }),
      },
    ];
    expect(findOverlaps({ definition: REFERENCE }, others)).toEqual([
      { automationId: 'a2', name: 'Post promo', keyword: 'Pricing' },
    ]);
  });

  it('two all-posts automations overlap', () => {
    expect(
      findOverlaps({ definition: REFERENCE }, [{ id: 'a2', name: 'A2', definition: REFERENCE }]),
    ).toEqual([{ automationId: 'a2', name: 'A2', keyword: 'pricing' }]);
  });

  it('no other automations means no warnings', () => {
    expect(findOverlaps({ definition: REFERENCE }, [])).toEqual([]);
  });

  it('no warning when one side has no dm step', () => {
    expect(
      findOverlaps({ definition: REFERENCE }, [{ id: 'a2', name: 'A2', definition: ACK_ONLY }]),
    ).toEqual([]);
    expect(
      findOverlaps({ definition: ACK_ONLY }, [{ id: 'a2', name: 'A2', definition: REFERENCE }]),
    ).toEqual([]);
  });

  it('post lists overlap only when they intersect', () => {
    const candidate = { definition: withTrigger({ posts: ['p1', 'p2'] }) };
    expect(
      findOverlaps(candidate, [
        { id: 'a2', name: 'A2', definition: withTrigger({ posts: ['p2', 'p3'] }) },
      ]),
    ).toEqual([{ automationId: 'a2', name: 'A2', keyword: 'pricing' }]);
    expect(
      findOverlaps(candidate, [
        { id: 'a2', name: 'A2', definition: withTrigger({ posts: ['p3'] }) },
      ]),
    ).toEqual([]);
  });

  it('different keywords do not overlap', () => {
    expect(
      findOverlaps({ definition: REFERENCE }, [
        { id: 'a2', name: 'A2', definition: withTrigger({ keywords: ['price'] }) },
      ]),
    ).toEqual([]);
  });

  it('keywords compare after NFKC and lower-casing', () => {
    expect(
      findOverlaps({ definition: withTrigger({ keywords: [FULL_WIDTH_PRICING] }) }, [
        { id: 'a2', name: 'A2', definition: REFERENCE },
      ]),
    ).toEqual([{ automationId: 'a2', name: 'A2', keyword: 'pricing' }]);
  });

  it('one entry per other automation and shared keyword', () => {
    const candidate = { definition: withTrigger({ keywords: ['pricing', 'cost'] }) };
    const others = [
      {
        id: 'a2',
        name: 'A2',
        definition: withTrigger({ keywords: ['cost', 'Pricing', 'pricing'] }),
      },
      { id: 'a3', name: 'A3', definition: withTrigger({ keywords: ['pricing'] }) },
    ];
    expect(findOverlaps(candidate, others)).toEqual([
      { automationId: 'a2', name: 'A2', keyword: 'cost' },
      { automationId: 'a2', name: 'A2', keyword: 'Pricing' },
      { automationId: 'a3', name: 'A3', keyword: 'pricing' },
    ]);
  });

  it("skips the candidate's own current version", () => {
    expect(
      findOverlaps({ id: 'a1', definition: REFERENCE }, [
        { id: 'a1', name: 'Self', definition: REFERENCE },
      ]),
    ).toEqual([]);
  });
});
