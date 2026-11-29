import type { UsageInfo } from '#platform/port/errors';

export type EchoMode = 'emit' | 'withhold' | { delayMs: number };
const BEFORE_WRITE_CAUSES = ['refused', 'dns', 'connect_timeout'] as const;
export type BeforeWriteCause = (typeof BEFORE_WRITE_CAUSES)[number];
export type AfterWriteCause = 'timeout' | 'reset';
export type AfterWriteOptions = { landed: boolean; echo?: EchoMode };
export type CodeOptions = {
  landed?: boolean;
  echo?: EchoMode;
  message?: string;
  httpStatus?: number;
  usage?: UsageInfo;
};
export type SuccessOptions = { echo?: EchoMode; recipientId?: string; fields?: string[] };

export type FakeOutcome =
  | {
      readonly kind: 'success';
      // null means not specified; DM methods then emit.
      readonly echo: EchoMode | null;
      readonly usage: UsageInfo | null;
      readonly recipientId: string | null;
      readonly fields: readonly string[] | null;
    }
  | {
      readonly kind: 'after_write_network';
      readonly cause: AfterWriteCause;
      readonly landed: boolean;
      readonly echo: EchoMode | null;
    }
  | { readonly kind: 'before_write_network'; readonly cause: BeforeWriteCause }
  | { readonly kind: 'server_error'; readonly withMetaBody: boolean }
  | {
      readonly kind: 'meta_error';
      readonly code: number;
      readonly subcode: number | null;
      readonly httpStatus: number;
      readonly message: string | null;
      readonly landed: boolean;
      readonly echo: EchoMode | null;
      readonly usage: UsageInfo | null;
    }
  | { readonly kind: 'read_error' };

// A code no ADR-0005 row lists, so classify falls back to the HTTP status.
const UNKNOWN_CODE = 999999;
// A 613 subcode no ADR-0005 row lists.
const UNKNOWN_613_SUBCODE = 424242;

function show(value: unknown): string {
  return typeof value === 'string' ? JSON.stringify(value) : String(value);
}

function nonNegativeInt(name: string, value: number): number {
  if (!Number.isInteger(value) || value < 0) {
    throw new RangeError(`${name}: expected a non-negative integer, got ${show(value)}`);
  }
  return value;
}

function finiteNonNegative(name: string, value: number): number {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name}: expected a finite non-negative number, got ${show(value)}`);
  }
  return value;
}

function validBoolean(name: string, value: boolean): boolean {
  if (typeof value !== 'boolean') {
    throw new TypeError(`${name}: expected a boolean, got ${show(value)}`);
  }
  return value;
}

function validMessage(message: string): string {
  if (typeof message !== 'string') {
    throw new TypeError(`message: expected a string, got ${show(message)}`);
  }
  return message;
}

function validUsage(usage: UsageInfo): UsageInfo {
  return {
    maxPercent: finiteNonNegative('usage.maxPercent', usage.maxPercent),
    regainAccessMs:
      usage.regainAccessMs === null
        ? null
        : finiteNonNegative('usage.regainAccessMs', usage.regainAccessMs),
  };
}

function validEcho(name: string, echo: EchoMode | undefined): EchoMode | null {
  if (echo === undefined) return null;
  if (echo === 'emit' || echo === 'withhold') return echo;
  if (typeof echo === 'object' && echo !== null && typeof echo.delayMs === 'number') {
    return { delayMs: finiteNonNegative(`${name}.delayMs`, echo.delayMs) };
  }
  throw new TypeError(`${name}: expected 'emit', 'withhold' or { delayMs }, got ${show(echo)}`);
}

function validRecipientId(recipientId: string): string {
  if (typeof recipientId !== 'string') {
    throw new TypeError(`recipientId: expected a string, got ${show(recipientId)}`);
  }
  if (recipientId === '') {
    throw new RangeError(`recipientId: expected a non-empty string, got ${show(recipientId)}`);
  }
  return recipientId;
}

function validFields(fields: string[]): string[] {
  if (!Array.isArray(fields) || !fields.every((field) => typeof field === 'string')) {
    throw new TypeError(`fields: expected an array of strings, got ${show(fields)}`);
  }
  return [...fields];
}

export function success(opts: SuccessOptions = {}): FakeOutcome {
  return {
    kind: 'success',
    echo: validEcho('echo', opts.echo),
    usage: null,
    recipientId: opts.recipientId === undefined ? null : validRecipientId(opts.recipientId),
    fields: opts.fields === undefined ? null : validFields(opts.fields),
  };
}

function afterWrite(cause: AfterWriteCause, opts: AfterWriteOptions): FakeOutcome {
  return {
    kind: 'after_write_network',
    cause,
    landed: validBoolean('landed', opts.landed),
    echo: validEcho('echo', opts.echo),
  };
}

export function timeoutAfterSend(opts: AfterWriteOptions): FakeOutcome {
  return afterWrite('timeout', opts);
}

export function resetAfterSend(opts: AfterWriteOptions): FakeOutcome {
  return afterWrite('reset', opts);
}

export function code(
  c: number,
  subcode: number | null = null,
  opts: CodeOptions = {},
): FakeOutcome {
  const metaCode = nonNegativeInt('code', c);
  const metaSubcode = subcode === null ? null : nonNegativeInt('subcode', subcode);
  const httpStatus = opts.httpStatus ?? 400;
  if (!Number.isInteger(httpStatus) || httpStatus < 400 || httpStatus > 599) {
    throw new RangeError(`httpStatus: expected an integer in [400, 599], got ${show(httpStatus)}`);
  }
  return {
    kind: 'meta_error',
    code: metaCode,
    subcode: metaSubcode,
    httpStatus,
    message: opts.message === undefined ? null : validMessage(opts.message),
    landed: opts.landed === undefined ? false : validBoolean('landed', opts.landed),
    echo: validEcho('echo', opts.echo),
    usage: opts.usage === undefined ? null : validUsage(opts.usage),
  };
}

export function beforeWrite(cause: BeforeWriteCause): FakeOutcome {
  if (!BEFORE_WRITE_CAUSES.includes(cause)) {
    throw new TypeError(
      `cause: expected one of ${BEFORE_WRITE_CAUSES.map(show).join(', ')}, got ${show(cause)}`,
    );
  }
  return { kind: 'before_write_network', cause };
}

export function serverError(opts: { withMetaBody: boolean }): FakeOutcome {
  return { kind: 'server_error', withMetaBody: validBoolean('withMetaBody', opts.withMetaBody) };
}

export function usage(maxPercent: number, regainAccessMs?: number): FakeOutcome {
  return {
    kind: 'success',
    echo: null,
    usage: validUsage({ maxPercent, regainAccessMs: regainAccessMs ?? null }),
    recipientId: null,
    fields: null,
  };
}

export function readError(): FakeOutcome {
  return { kind: 'read_error' };
}

// One builder per row of ADR-0005's error table. `expired` has none: it is the engine's
// reply_comment 24h guard, which makes no Meta call.
export function unknownCodeOn5xx(opts?: CodeOptions): FakeOutcome {
  return code(UNKNOWN_CODE, null, { httpStatus: 500, ...opts });
}

export function code1357046(opts?: CodeOptions): FakeOutcome {
  return code(1, 1357046, opts);
}

export function code2(opts?: CodeOptions): FakeOutcome {
  return code(2, null, opts);
}

export type RateLimitCode = 32 | 17 | 80002 | 80006 | 4 | 341;

export function rateLimit(c: RateLimitCode, opts?: CodeOptions): FakeOutcome {
  return code(c, null, opts);
}

export function rateLimit613(opts?: CodeOptions): FakeOutcome {
  return code(613, 2534040, opts);
}

export function abuse613(opts?: CodeOptions): FakeOutcome {
  return code(613, 2018338, opts);
}

export function unknown613(opts?: CodeOptions): FakeOutcome {
  return code(613, UNKNOWN_613_SUBCODE, opts);
}

export function policyBlock368(opts?: CodeOptions): FakeOutcome {
  return code(368, null, opts);
}

export function abuse1996(opts?: CodeOptions): FakeOutcome {
  return code(613, 1996, opts);
}

export type WindowClosedSubcode = 2534022 | 2018278 | 2018108;

export function windowClosed(
  subcode: WindowClosedSubcode = 2534022,
  opts?: CodeOptions,
): FakeOutcome {
  return code(10, subcode, opts);
}

export function alreadyReplied(opts?: CodeOptions): FakeOutcome {
  return code(10900, null, { message: 'Already replied', ...opts });
}

export function code551(opts?: CodeOptions): FakeOutcome {
  return code(551, null, opts);
}

export function code2534025(opts?: CodeOptions): FakeOutcome {
  return code(100, 2534025, opts);
}

export function code2534041(opts?: CodeOptions): FakeOutcome {
  return code(200, 2534041, opts);
}

export function reauth190(opts?: CodeOptions): FakeOutcome {
  return code(190, null, opts);
}

export function unknown4xx(opts?: CodeOptions): FakeOutcome {
  return code(UNKNOWN_CODE, null, { httpStatus: 400, ...opts });
}

// ADR-0005 pauses sends at a usage of 90 or more.
export function usageAt90(regainAccessMs?: number): FakeOutcome {
  return usage(90, regainAccessMs);
}

export function usageAbove90(regainAccessMs?: number): FakeOutcome {
  return usage(95, regainAccessMs);
}
