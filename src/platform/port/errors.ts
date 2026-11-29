export const ERROR_CLASSES = [
  'retryable',
  'ambiguous',
  'rate_limited',
  'abuse_warning',
  'window_closed',
  'already_done',
  'permanent',
  'expired',
] as const;
export type ErrorClass = (typeof ERROR_CLASSES)[number];

export type ErrorPhase = 'before_write' | 'after_write';

export type UsageInfo = { maxPercent: number; regainAccessMs: number | null };

export type PauseAction =
  'pause_account' | 'pause_app' | 'paused_abuse' | 'pause_1996' | 'reauth_required' | null;

export interface PlatformErrorInit {
  errorClass: ErrorClass;
  code: number | null;
  subcode: number | null;
  phase: ErrorPhase | null;
  httpStatus: number | null;
  action: PauseAction;
  usage: UsageInfo | null;
  metaMessage: string | null;
}

export class PlatformError extends Error {
  override readonly name = 'PlatformError';
  readonly errorClass: ErrorClass;
  readonly code: number | null;
  readonly subcode: number | null;
  readonly phase: ErrorPhase | null;
  readonly httpStatus: number | null;
  readonly action: PauseAction;
  readonly usage: UsageInfo | null;

  constructor(init: PlatformErrorInit) {
    const summary = `Platform call failed: ${init.errorClass} (http ${String(init.httpStatus)}, code ${String(init.code)}/${String(init.subcode)}, ${String(init.phase)})`;
    super(init.metaMessage === null ? summary : `${summary}: ${init.metaMessage}`);
    this.errorClass = init.errorClass;
    this.code = init.code;
    this.subcode = init.subcode;
    this.phase = init.phase;
    this.httpStatus = init.httpStatus;
    this.action = init.action;
    this.usage = init.usage;
  }
}
