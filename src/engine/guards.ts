import type { Channel } from '#db/enums';

const HOUR_MS = 3_600_000;
const DAY_MS = 24 * HOUR_MS;

type WindowFailure = 'window_closed' | 'expired';

interface WindowInput {
  channel: Channel;
  // Part of the caller contract; ADR-0005 gives every send purpose the same window, so it is not read.
  purpose: 'step' | 'prompt' | 'retry_prompt';
  now: Date;
  triggerCommentAt: Date;
  lastInboundAt: Date | null;
  skewMs: number;
}

type WindowResult = { ok: true } | { ok: false; errorClass: WindowFailure };

const WINDOWS = {
  private_reply: { limitMs: 7 * DAY_MS, failure: 'window_closed' },
  dm: { limitMs: DAY_MS, failure: 'window_closed' },
  public_reply: { limitMs: DAY_MS, failure: 'expired' },
} as const satisfies Record<Channel, { limitMs: number; failure: WindowFailure }>;

function assertValidDate(name: string, value: Date): void {
  if (Number.isNaN(value.getTime())) {
    throw new RangeError(`checkWindow: invalid ${name}: ${String(value)}`);
  }
}

export function checkWindow(input: WindowInput): WindowResult {
  const { channel, now, triggerCommentAt, lastInboundAt, skewMs } = input;
  assertValidDate('now', now);
  if (!Number.isFinite(skewMs) || skewMs < 0) {
    throw new RangeError(
      `checkWindow: skewMs must be a finite non-negative number, got ${String(skewMs)}`,
    );
  }
  const window = WINDOWS[channel];
  const reference = channel === 'dm' ? lastInboundAt : triggerCommentAt;
  // No inbound DM from the contact means no messaging window is open.
  if (reference === null) return { ok: false, errorClass: window.failure };
  assertValidDate(channel === 'dm' ? 'lastInboundAt' : 'triggerCommentAt', reference);

  // Skew shrinks the window so our clock lagging behind Meta's cannot send just past the limit.
  const ageMs = now.getTime() - reference.getTime();
  return ageMs < window.limitMs - skewMs ? { ok: true } : { ok: false, errorClass: window.failure };
}
