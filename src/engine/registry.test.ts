import { describe, expect, it } from 'vitest';
import type { DefinitionV1, StepV1 } from '#automations/definition';
import { STEP_TYPES } from '#automations/steps';
import type { Channel } from '#db/enums';
import type { ErrorClass, PauseAction } from '#platform/port/errors';
import { PlatformError } from '#platform/port/errors';
import { channelForStep } from './channel.ts';
import { decideAction } from './error-policy.ts';
import { assertSameStepKeys } from './registry.ts';

const ADR_0003_KEY_SET =
  'ADR-0003: "The key-set check fails worker startup and CI when the registries diverge"';
const ADR_0005_CHANNEL =
  'ADR-0005: "the first DM-sending step of a run goes out as the private reply to the trigger comment, later DM steps are in-window DMs"';
const SPEC_DECIDE_ACTION = 'Spec: "`decideAction` maps classes and their port `action`"';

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
  onTimeout: 'end',
  onInvalidExhausted: 'end',
};
const LINK: Extract<StepV1, { type: 'send_message' }> = {
  id: 'link',
  type: 'send_message',
  text: 'Here you go: https://example.com ({{email}})',
};

const TRIGGER: DefinitionV1['trigger'] = {
  type: 'comment.keyword',
  posts: 'all',
  keywords: ['pricing'],
  match: 'word',
};
const REFERENCE: DefinitionV1 = { schemaVersion: 1, trigger: TRIGGER, steps: [ACK, ASK, LINK] };
const COLLECT_FIRST: DefinitionV1 = {
  schemaVersion: 1,
  trigger: TRIGGER,
  steps: [ASK, LINK, { ...LINK, id: 'thanks', text: 'Thanks!' }],
};
// The same step types in another order: only positional selection gets every row right.
const MESSAGE_FIRST: DefinitionV1 = {
  schemaVersion: 1,
  trigger: TRIGGER,
  steps: [LINK, ASK, ACK],
};

function thrownMessage(call: () => void): string {
  try {
    call();
  } catch (error) {
    if (error instanceof Error) return error.message;
    throw error;
  }
  throw new Error('expected the call to throw');
}

describe(`${ADR_0003_KEY_SET}: assertSameStepKeys`, () => {
  it('passes for equal sets in a different order', () => {
    expect(() =>
      assertSameStepKeys(STEP_TYPES, ['send_message', 'collect_input', 'reply_comment']),
    ).not.toThrow();
  });

  it('names only the definition key with no executor', () => {
    const message = thrownMessage(() =>
      assertSameStepKeys(STEP_TYPES, ['reply_comment', 'send_message']),
    );
    expect(message).toContain('collect_input');
    expect(message).not.toContain('reply_comment');
  });

  it('names only the executor key with no definition', () => {
    const message = thrownMessage(() =>
      assertSameStepKeys(STEP_TYPES, [...STEP_TYPES, 'send_email']),
    );
    expect(message).toContain('send_email');
    expect(message).not.toContain('reply_comment');
  });

  it('names the missing keys on both sides at once', () => {
    const message = thrownMessage(() =>
      assertSameStepKeys(STEP_TYPES, ['reply_comment', 'send_message', 'send_email']),
    );
    expect(message).toContain('collect_input');
    expect(message).toContain('send_email');
  });
});

describe(`${ADR_0005_CHANNEL}: channelForStep`, () => {
  it.each<[string, number, Channel]>([
    ['ack', 0, 'public_reply'],
    ['ask', 1, 'private_reply'],
    ['link', 2, 'dm'],
  ])('reference flow: step %s (cursor %s) -> %s', (_id, cursor, channel) => {
    expect(channelForStep(REFERENCE, cursor)).toBe(channel);
  });

  it.each<[string, number, Channel]>([
    ['ask', 0, 'private_reply'],
    ['link', 1, 'dm'],
    ['thanks', 2, 'dm'],
  ])('collect-first flow: step %s (cursor %s) -> %s', (_id, cursor, channel) => {
    expect(channelForStep(COLLECT_FIRST, cursor)).toBe(channel);
  });

  it.each<[string, number, Channel]>([
    ['link', 0, 'private_reply'],
    ['ask', 1, 'dm'],
    ['ack', 2, 'public_reply'],
  ])('message-first flow: step %s (cursor %s) -> %s', (_id, cursor, channel) => {
    expect(channelForStep(MESSAGE_FIRST, cursor)).toBe(channel);
  });

  it.each([-1, 3, 1.5, Number.NaN])('rejects cursor %s, naming it and the step count', (cursor) => {
    const call = (): Channel => channelForStep(REFERENCE, cursor);
    expect(call).toThrow(RangeError);
    expect(call).toThrow(String(cursor));
    expect(call).toThrow(/3 steps/);
  });
});

const platformError = (errorClass: ErrorClass, action: PauseAction): PlatformError =>
  new PlatformError({
    errorClass,
    code: null,
    subcode: null,
    phase: null,
    httpStatus: null,
    action,
    usage: null,
    metaMessage: null,
  });

describe(`${SPEC_DECIDE_ACTION}: decideAction`, () => {
  it.each<[ErrorClass, PauseAction, ReturnType<typeof decideAction>]>([
    ['ambiguous', null, 'ambiguous'],
    ['retryable', null, 'retry'],
    ['rate_limited', 'pause_account', 'pause_account'],
    ['rate_limited', 'pause_app', 'pause_app'],
    ['abuse_warning', 'paused_abuse', 'paused_abuse'],
    ['abuse_warning', 'pause_1996', 'pause_1996'],
    ['permanent', 'reauth_required', 'reauth_and_fail'],
    ['permanent', null, 'fail_terminal'],
    ['permanent', 'pause_account', 'fail_terminal'],
    ['window_closed', null, 'fail_terminal'],
    ['expired', null, 'fail_terminal'],
    ['already_done', null, 'already_done'],
  ])('%s with action %s -> %s', (errorClass, action, expected) => {
    expect(decideAction(platformError(errorClass, action))).toBe(expected);
  });

  it.each<[ErrorClass, PauseAction]>([
    ['rate_limited', null],
    ['rate_limited', 'paused_abuse'],
    ['rate_limited', 'reauth_required'],
    ['rate_limited', 'pause_1996'],
    ['abuse_warning', null],
    ['abuse_warning', 'pause_account'],
    ['abuse_warning', 'pause_app'],
  ])('throws on %s with mismatched action %s, naming both', (errorClass, action) => {
    const call = (): ReturnType<typeof decideAction> =>
      decideAction(platformError(errorClass, action));
    expect(call).toThrow(errorClass);
    expect(call).toThrow(String(action));
  });
});
