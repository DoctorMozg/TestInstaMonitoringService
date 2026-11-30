import { describe, expect, it } from 'vitest';
import { acceptsDm } from './timestamp-rule.ts';

const ADR_0002_TIMESTAMP =
  "ADR-0002: \"Accept only if the DM's Meta timestamp is at or after the `started_at` of the earliest attempt of the wait's prompt, minus the skew margin (5 s default). If the prompt has not been attempted, or the DM is older, store the inbox row as `routing_outcome = 'unmatched'`.\"";

const STARTED_AT = new Date('2026-01-01T00:10:00.000Z');
const SKEW_MS = 5_000;

function at(offsetMs: number): Date {
  return new Date(STARTED_AT.getTime() + offsetMs);
}

describe(`${ADR_0002_TIMESTAMP}`, () => {
  it('a prompt that has not been attempted rejects the DM', () => {
    expect(
      acceptsDm({ dmEventAt: at(60_000), earliestPromptStartedAt: null, skewMs: SKEW_MS }),
    ).toBe(false);
  });

  it('a DM exactly 5 s before the attempt started is accepted', () => {
    expect(
      acceptsDm({ dmEventAt: at(-SKEW_MS), earliestPromptStartedAt: STARTED_AT, skewMs: SKEW_MS }),
    ).toBe(true);
  });

  it('a DM 5.001 s before the attempt started is rejected', () => {
    expect(
      acceptsDm({
        dmEventAt: at(-SKEW_MS - 1),
        earliestPromptStartedAt: STARTED_AT,
        skewMs: SKEW_MS,
      }),
    ).toBe(false);
  });

  it('a DM after the attempt started is accepted', () => {
    expect(
      acceptsDm({ dmEventAt: at(1_000), earliestPromptStartedAt: STARTED_AT, skewMs: SKEW_MS }),
    ).toBe(true);
  });

  it('the margin comes from skewMs: with no skew a DM 1 ms early is rejected', () => {
    expect(acceptsDm({ dmEventAt: at(-1), earliestPromptStartedAt: STARTED_AT, skewMs: 0 })).toBe(
      false,
    );
    expect(acceptsDm({ dmEventAt: at(0), earliestPromptStartedAt: STARTED_AT, skewMs: 0 })).toBe(
      true,
    );
  });

  it('the margin comes from skewMs: with a 10 s skew a DM 10 s early is accepted and 10.001 s early is rejected', () => {
    const skewMs = 10_000;
    expect(acceptsDm({ dmEventAt: at(-skewMs), earliestPromptStartedAt: STARTED_AT, skewMs })).toBe(
      true,
    );
    expect(
      acceptsDm({ dmEventAt: at(-skewMs - 1), earliestPromptStartedAt: STARTED_AT, skewMs }),
    ).toBe(false);
  });

  it('an invalid dmEventAt is a RangeError, not a silent reject', () => {
    expect(() =>
      acceptsDm({
        dmEventAt: new Date(Number.NaN),
        earliestPromptStartedAt: STARTED_AT,
        skewMs: SKEW_MS,
      }),
    ).toThrow(RangeError);
  });
});
