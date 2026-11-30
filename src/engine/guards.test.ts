import { describe, expect, it } from 'vitest';
import type { Channel } from '#db/enums';
import { checkWindow } from './guards.ts';

const ADR_0005_WINDOW_GUARD =
  'ADR-0005: "a private reply needs the trigger comment (`runs.trigger_comment_at`) younger than 7 days, a DM needs `contacts.last_inbound_at` within 24h ... with the 5 s skew margin applied in the stricter direction. A failed guard is `window_closed`"';
const ADR_0005_EXPIRED =
  'ADR-0005: "A `reply_comment` older than 24h since the trigger comment ... is dropped as `expired`"';
const PUBLIC_BOUNDARY = 'CLAUDE.md: "Treat each public function as a boundary"';

type WindowInput = Parameters<typeof checkWindow>[0];
type WindowResult = ReturnType<typeof checkWindow>;

const SKEW_MS = 5000;
const SECOND = 1000;
const HOUR = 3_600_000;
const DAY = 24 * HOUR;
const NOW = new Date('2026-01-08T00:00:00Z');

const ago = (ms: number): Date => new Date(NOW.getTime() - ms);

const OK: WindowResult = { ok: true };
const CLOSED: WindowResult = { ok: false, errorClass: 'window_closed' };
const EXPIRED: WindowResult = { ok: false, errorClass: 'expired' };

// The old trigger comment makes a DM guard that reads the wrong reference fail.
const BASE: WindowInput = {
  channel: 'dm',
  purpose: 'step',
  now: NOW,
  triggerCommentAt: ago(30 * DAY),
  lastInboundAt: ago(HOUR),
  skewMs: SKEW_MS,
};

const check = (overrides: Partial<WindowInput>): ReturnType<typeof checkWindow> =>
  checkWindow({ ...BASE, ...overrides });

// Comment-based channels get a null lastInboundAt so they cannot borrow the DM rule.
const atAge = (channel: Channel, ageMs: number): WindowResult =>
  channel === 'dm'
    ? check({ channel, lastInboundAt: ago(ageMs) })
    : check({ channel, triggerCommentAt: ago(ageMs), lastInboundAt: null });

describe(`${ADR_0005_WINDOW_GUARD}: checkWindow`, () => {
  it.each<[Channel, string, number, WindowResult]>([
    ['private_reply', '7 days minus 6 s', 7 * DAY - 6 * SECOND, OK],
    ['private_reply', '7 days minus 4 s', 7 * DAY - 4 * SECOND, CLOSED],
    ['private_reply', '7 days minus skew minus 1 ms', 7 * DAY - SKEW_MS - 1, OK],
    ['private_reply', '7 days minus skew', 7 * DAY - SKEW_MS, CLOSED],
    ['dm', '24 h minus 6 s', DAY - 6 * SECOND, OK],
    ['dm', '24 h minus 4 s', DAY - 4 * SECOND, CLOSED],
    ['dm', '24 h minus skew minus 1 ms', DAY - SKEW_MS - 1, OK],
    ['dm', '24 h minus skew', DAY - SKEW_MS, CLOSED],
  ])('%s at %s', (channel, _label, ageMs, expected) => {
    expect(atAge(channel, ageMs)).toEqual(expected);
  });

  it('DM with null last_inbound_at fails window_closed', () => {
    expect(check({ lastInboundAt: null })).toEqual(CLOSED);
  });

  it.each<WindowInput['purpose']>(['step', 'prompt', 'retry_prompt'])(
    'DM guard is the same for purpose %s',
    (purpose) => {
      expect(check({ purpose, lastInboundAt: ago(DAY - SKEW_MS - 1) })).toEqual(OK);
      expect(check({ purpose, lastInboundAt: ago(DAY - SKEW_MS) })).toEqual(CLOSED);
    },
  );

  it('skewMs 0 is valid: does not throw and DM at 24 h minus 1 ms passes', () => {
    const call = (): WindowResult => check({ skewMs: 0, lastInboundAt: ago(DAY - 1) });
    expect(call).not.toThrow();
    expect(call()).toEqual(OK);
  });
});

describe(`${ADR_0005_EXPIRED}: checkWindow`, () => {
  it.each<[string, number, WindowResult]>([
    ['24 h minus 6 s', DAY - 6 * SECOND, OK],
    ['24 h minus 4 s', DAY - 4 * SECOND, EXPIRED],
    ['24 h minus skew minus 1 ms', DAY - SKEW_MS - 1, OK],
    ['24 h minus skew', DAY - SKEW_MS, EXPIRED],
    ['25 h', DAY + HOUR, EXPIRED],
  ])('reply_comment at %s', (_label, ageMs, expected) => {
    expect(atAge('public_reply', ageMs)).toEqual(expected);
  });
});

describe(`${PUBLIC_BOUNDARY}: checkWindow`, () => {
  const INVALID = new Date('not a date');

  it.each<[string, Partial<WindowInput>]>([
    ['now', { now: INVALID }],
    ['triggerCommentAt', { channel: 'private_reply', triggerCommentAt: INVALID }],
    ['lastInboundAt', { lastInboundAt: INVALID }],
  ])('rejects an invalid %s, naming it', (name, overrides) => {
    const call = (): WindowResult => check(overrides);
    expect(call).toThrow(RangeError);
    expect(call).toThrow(name);
  });

  it.each([-1, Number.NaN, Number.POSITIVE_INFINITY])('rejects skewMs %s, naming it', (skewMs) => {
    const call = (): WindowResult => check({ skewMs });
    expect(call).toThrow(RangeError);
    expect(call).toThrow(String(skewMs));
  });
});
