import { readdirSync, readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import type { DefinitionV1, StepV1 } from '../../src/automations/definition.ts';
import { parseStoredDefinition } from '../../src/automations/definition.ts';
import { findOverlaps } from '../../src/automations/overlap.ts';
import { validateForPublish } from '../../src/automations/publish-validator.ts';
import { TRIGGERS, postScoped } from '../../src/automations/triggers.ts';
import { rawStepTypeAt, upcast } from '../../src/automations/upcast.ts';

const ADR_0003_FIXTURES =
  'ADR-0003: "Fixture test: every committed v1 definition parses against the current registry and matches its stored snapshot"';
const ADR_0008_ROW_15 =
  'ADR-0008 row 15: "later `schemaVersion`s keep `steps[].type` at the same path"';
const ADR_0003_TRIGGER_REGISTRY =
  'ADR-0003: "Trigger and validator registries live in `automations/` (schemas, matching, key functions)"';
const ADR_0003_OVERLAP =
  'ADR-0003: "Publish compares the new definition with the account\'s other enabled automations and shows an overlap warning (same keyword, overlapping scope, both containing a `dm` step). It does not reject"';

const FIXTURES_DIR = new URL('../fixtures/definitions/', import.meta.url);
// Read from disk so a newly committed fixture is covered without editing this file.
const FIXTURE_FILES = readdirSync(FIXTURES_DIR)
  .filter((file) => file.endsWith('.json'))
  .sort();

type CollectStep = Extract<StepV1, { type: 'collect_input' }>;

const REFERENCE: DefinitionV1 = {
  schemaVersion: 1,
  trigger: { type: 'comment.keyword', posts: 'all', keywords: ['pricing'], match: 'word' },
  steps: [
    { id: 'ack', type: 'reply_comment', text: 'Sent you a DM!' },
    {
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
    },
    { id: 'link', type: 'send_message', text: 'Here you go: https://example.com ({{email}})' },
  ],
};

function loadRaw(file: string): Record<string, unknown> {
  const raw: unknown = JSON.parse(readFileSync(new URL(file, FIXTURES_DIR), 'utf8'));
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new Error(`${file}: expected a JSON object`);
  }
  return { ...raw };
}

function loadDefinition(file: string): DefinitionV1 {
  const result = parseStoredDefinition(loadRaw(file));
  if (!result.ok) throw new Error(`${file}: ${result.error}`);
  return result.definition;
}

describe(`${ADR_0003_FIXTURES}: tests/fixtures/definitions`, () => {
  it('the four v1 fixtures are committed', () => {
    expect(FIXTURE_FILES).toEqual(
      expect.arrayContaining([
        'collect-first.json',
        'post-scoped.json',
        'reference-flow.json',
        'two-collects.json',
      ]),
    );
  });

  it.each(FIXTURE_FILES)(
    '%s parses against the current registry and matches its stored snapshot',
    (file) => {
      // loadDefinition throws on a parse failure, so the snapshot is only reached for a valid fixture.
      expect(loadDefinition(file)).toMatchSnapshot();
    },
  );

  it.each([
    { file: 'two-collects.json', collects: 2, maxRetries: 2, timeout: '24h' },
    { file: 'collect-first.json', collects: 1, maxRetries: 2, timeout: '24h' },
    { file: 'post-scoped.json', collects: 1, maxRetries: 1, timeout: '48h' },
  ])(
    '$file gets defaults for omitted fields and keeps explicit ones',
    ({ file, collects, maxRetries, timeout }) => {
      const definition = loadDefinition(file);
      const collectSteps = definition.steps.filter(
        (step): step is CollectStep => step.type === 'collect_input',
      );

      expect(definition.trigger.match).toBe('word');
      expect(
        collectSteps.map((step) => ({
          maxRetries: step.maxRetries,
          timeout: step.timeout,
          onTimeout: step.onTimeout,
          onInvalidExhausted: step.onInvalidExhausted,
        })),
      ).toEqual(
        Array.from({ length: collects }, () => ({
          maxRetries,
          timeout,
          onTimeout: 'end',
          onInvalidExhausted: 'end',
        })),
      );
    },
  );

  it.each(FIXTURE_FILES)('%s passes publish validation', (file) => {
    expect(validateForPublish(loadRaw(file))).toEqual({
      ok: true,
      definition: loadDefinition(file),
    });
  });

  it.each([
    { file: 'reference-flow.json', types: ['reply_comment', 'collect_input', 'send_message'] },
    { file: 'two-collects.json', types: ['collect_input', 'collect_input', 'send_message'] },
    { file: 'collect-first.json', types: ['collect_input', 'send_message', 'send_message'] },
    { file: 'post-scoped.json', types: ['reply_comment', 'collect_input', 'send_message'] },
  ])('$file has the expected step types in order', ({ file, types }) => {
    expect(loadDefinition(file).steps.map((step) => step.type)).toEqual(types);
  });

  it("reference-flow.json is the design doc's reference automation", () => {
    expect(loadDefinition('reference-flow.json')).toEqual(REFERENCE);
  });
});

describe(`${ADR_0008_ROW_15}: rawStepTypeAt`, () => {
  it.each(FIXTURE_FILES)('rawStepTypeAt finds steps[i].type in %s after upcast', (file) => {
    const definition = loadDefinition(file);
    const raw = loadRaw(file);
    const types = definition.steps.map((step) => step.type);

    expect(definition.steps.map((_, i) => rawStepTypeAt(upcast(definition), i))).toEqual(types);
    expect(definition.steps.map((_, i) => rawStepTypeAt(raw, i))).toEqual(types);
    expect(rawStepTypeAt(upcast(definition), definition.steps.length)).toBeNull();
  });
});

describe(`${ADR_0003_TRIGGER_REGISTRY}: TRIGGERS schema`, () => {
  it.each(FIXTURE_FILES)(
    'the registry schema parses the trigger of %s as the definition does',
    (file) => {
      const definition = loadDefinition(file);
      const schema = TRIGGERS[definition.trigger.type].schema;
      expect(schema.parse(loadRaw(file)['trigger'])).toEqual(definition.trigger);
    },
  );

  it.each([
    { label: 'an unknown key', patch: { foo: 1 } },
    { label: 'no keywords', patch: { keywords: [] } },
    { label: 'an empty post list', patch: { posts: [] } },
    { label: 'an empty post id', patch: { posts: [''] } },
    { label: 'an unknown match mode', patch: { match: 'substring' } },
    { label: 'an unknown trigger type', patch: { type: 'dm.keyword' } },
  ])('the registry schema and the definition both reject $label', ({ patch }) => {
    const raw = loadRaw('reference-flow.json');
    const bad = { ...loadDefinition('reference-flow.json').trigger, ...patch };
    expect(TRIGGERS['comment.keyword'].schema.safeParse(bad).success).toBe(false);
    expect(parseStoredDefinition({ ...raw, trigger: bad }).ok).toBe(false);
  });
});

describe(`${ADR_0003_OVERLAP}: fixtures`, () => {
  it('post-scoped.json overlaps reference-flow.json without a rejection', () => {
    const postScopedDefinition = loadDefinition('post-scoped.json');
    const referenceDefinition = loadDefinition('reference-flow.json');

    expect(
      findOverlaps({ definition: postScopedDefinition }, [
        { id: 'ref', name: 'Reference', definition: referenceDefinition },
      ]),
    ).toEqual([{ automationId: 'ref', name: 'Reference', keyword: 'pricing' }]);
    expect(postScoped(postScopedDefinition.trigger)).toBe(true);
    expect(postScoped(referenceDefinition.trigger)).toBe(false);
  });

  it.each(['two-collects.json', 'collect-first.json'])(
    '%s shares no keyword with reference-flow.json or post-scoped.json',
    (file) => {
      const others = ['reference-flow.json', 'post-scoped.json'].map((other) => ({
        id: other,
        name: other,
        definition: loadDefinition(other),
      }));
      expect(findOverlaps({ definition: loadDefinition(file) }, others)).toEqual([]);
    },
  );
});
