import {
  PlatformError,
  type ErrorClass,
  type ErrorPhase,
  type PauseAction,
  type UsageInfo,
} from './errors.ts';

export type RawPlatformFailure = {
  httpStatus: number | null;
  code: number | null;
  subcode: number | null;
  message: string | null;
  phase: ErrorPhase;
  hasMetaErrorBody: boolean;
  usage: UsageInfo | null;
};

export type ClassifyContext = {
  channel: 'public_reply' | 'private_reply' | 'dm';
  retryAfterAmbiguous: boolean;
  alreadyRepliedPattern: RegExp;
};

type Outcome = { errorClass: ErrorClass; action: PauseAction };

const ACCOUNT_RATE_CODES = new Set([32, 17, 80002, 80006]);
const APP_RATE_CODES = new Set([4, 341]);
const RATE_LIMIT_613_SUBCODES = new Set([2534040]);
const WINDOW_CLOSED_10_SUBCODES = new Set([2534022, 2018278, 2018108]);
const ALREADY_REPLIED_CODE = 10900;

// ADR-0005: 551 and 100/2534025 are permanent unless their text says "already replied".
function isAlreadyRepliedCandidate(code: number | null, subcode: number | null): boolean {
  return code === 551 || (code === 100 && subcode === 2534025);
}

function isAlreadyReplied(raw: RawPlatformFailure, ctx: ClassifyContext): boolean {
  if (ctx.channel !== 'private_reply' || !ctx.retryAfterAmbiguous) return false;
  if (raw.code === ALREADY_REPLIED_CODE) return true;
  // search() matches from index 0 and restores lastIndex, so a g-flagged pattern stays stable.
  return (
    isAlreadyRepliedCandidate(raw.code, raw.subcode) &&
    raw.message !== null &&
    raw.message.search(ctx.alreadyRepliedPattern) !== -1
  );
}

function knownCodeOutcome(code: number | null, subcode: number | null): Outcome | null {
  if (code === null) return null;
  if (ACCOUNT_RATE_CODES.has(code)) return { errorClass: 'rate_limited', action: 'pause_account' };
  if (APP_RATE_CODES.has(code)) return { errorClass: 'rate_limited', action: 'pause_app' };
  if (isAlreadyRepliedCandidate(code, subcode)) return { errorClass: 'permanent', action: null };
  switch (code) {
    case 1:
    case 2:
      return { errorClass: 'ambiguous', action: null };
    case 613:
      if (subcode === 1996) return { errorClass: 'abuse_warning', action: 'pause_1996' };
      if (subcode !== null && RATE_LIMIT_613_SUBCODES.has(subcode)) {
        return { errorClass: 'rate_limited', action: 'pause_account' };
      }
      // ADR-0005 treats any unrecognized 613 subcode as an abuse signal, the safer reading.
      return { errorClass: 'abuse_warning', action: 'paused_abuse' };
    case 368:
      return { errorClass: 'abuse_warning', action: 'paused_abuse' };
    case 10:
      return subcode !== null && WINDOW_CLOSED_10_SUBCODES.has(subcode)
        ? { errorClass: 'window_closed', action: null }
        : null;
    case 200:
      return subcode === 2534041 ? { errorClass: 'permanent', action: null } : null;
    case 190:
      return { errorClass: 'permanent', action: 'reauth_required' };
    default:
      return null;
  }
}

function transportOutcome(raw: RawPlatformFailure): Outcome {
  const status = raw.httpStatus;
  if (status !== null && status >= 500 && status < 600) {
    return { errorClass: raw.hasMetaErrorBody ? 'retryable' : 'ambiguous', action: null };
  }
  if (status !== null && status >= 400 && status < 500) {
    return { errorClass: 'permanent', action: null };
  }
  // Once the request may have been written, its effect is unknown.
  return { errorClass: raw.phase === 'before_write' ? 'retryable' : 'ambiguous', action: null };
}

export function classify(raw: RawPlatformFailure, ctx: ClassifyContext): PlatformError {
  // ADR-0005: after an ambiguous private reply, "already replied" text beats the code class.
  const outcome: Outcome = isAlreadyReplied(raw, ctx)
    ? { errorClass: 'already_done', action: null }
    : (knownCodeOutcome(raw.code, raw.subcode) ?? transportOutcome(raw));
  return new PlatformError({
    ...outcome,
    code: raw.code,
    subcode: raw.subcode,
    phase: raw.phase,
    httpStatus: raw.httpStatus,
    usage: raw.usage,
    metaMessage: raw.message,
  });
}
