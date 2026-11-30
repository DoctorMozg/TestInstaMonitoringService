import { z } from 'zod';
import { JOB_KIND_VALUES, type JobKind } from '#db/enums';

type KindSpec = {
  priority: 0 | 1 | 2 | 3;
  maxAttempts: number;
  currentPayloadV: number;
  bodySchemas: Record<number, z.ZodType>;
};

const BASE_BACKOFF_MS = 5_000;
const MAX_BACKOFF_MS = 900_000;
const BUCKET_MS = 900_000;
const SEND_MAX_ATTEMPTS = 5;
const DEFAULT_MAX_ATTEMPTS = 10;

export type { JobKind };

export const JOB_KINDS = JOB_KIND_VALUES;

export const SEND_KINDS = [
  'execute_step',
  'send_prompt',
  'send_retry_prompt',
] as const satisfies readonly JobKind[];
export type SendKind = (typeof SEND_KINDS)[number];

export function isSendKind(kind: string): kind is SendKind {
  return (SEND_KINDS as readonly string[]).includes(kind);
}

export const DEAD_REASONS = ['max_attempts', 'unknown_payload_v', 'malformed_payload'] as const;

const id = z.string().min(1);
const daySchema = z.iso.date();

export const KIND_SPECS: Readonly<Record<JobKind, Readonly<KindSpec>>> = {
  process_inbox: {
    priority: 0,
    maxAttempts: DEFAULT_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: { 1: z.strictObject({ inboxEventId: id }) },
  },
  wait_timeout: {
    priority: 1,
    maxAttempts: DEFAULT_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: { 1: z.strictObject({ waitId: id }) },
  },
  reroute_unmatched: {
    priority: 1,
    maxAttempts: DEFAULT_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: { 1: z.strictObject({ waitId: id, aliasId: id }) },
  },
  execute_step: {
    priority: 2,
    maxAttempts: SEND_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: { 1: z.strictObject({ runId: id, cursorSeq: z.int().min(0) }) },
  },
  send_prompt: {
    priority: 2,
    maxAttempts: SEND_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: { 1: z.strictObject({ waitId: id }) },
  },
  send_retry_prompt: {
    priority: 2,
    maxAttempts: SEND_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: {
      // ADR-0002: the router increments invalid_count before it enqueues the retry, so 0 never reaches here.
      1: z.strictObject({ waitId: id, invalidCount: z.int().min(1) }),
    },
  },
  cancel_runs: {
    priority: 3,
    maxAttempts: DEFAULT_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: {
      1: z.strictObject({ automationVersionId: id, requestId: id, requestedAt: z.iso.datetime() }),
    },
  },
  subscription_check: {
    priority: 3,
    // ADR-0008 row 10: few attempts suffice because the next bucket enqueues a fresh job.
    maxAttempts: 3,
    currentPayloadV: 1,
    bodySchemas: { 1: z.strictObject({ accountId: id }) },
  },
  retention_sweep: {
    priority: 3,
    maxAttempts: DEFAULT_MAX_ATTEMPTS,
    currentPayloadV: 1,
    bodySchemas: { 1: z.strictObject({ day: daySchema }) },
  },
};

export const REMOVED_READERS: ReadonlyArray<{ kind: JobKind; payloadV: number }> = [];

export function backoffMs(attempts: number, random: () => number = Math.random): number {
  if (!Number.isSafeInteger(attempts) || attempts < 1) {
    throw new RangeError(`invalid attempts ${String(attempts)}: expected an integer >= 1`);
  }
  const ceilingMs = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * 2 ** (attempts - 1));
  const r = random();
  if (!(r >= 0 && r <= 1)) {
    throw new RangeError(`random() returned ${String(r)}: expected a value in [0, 1]`);
  }
  // Send kinds use the same formula: ADR-0005 specifies only "full jitter".
  return Math.floor(r * ceilingMs);
}

// ":" separates key fields, so "reroute:a:b:c" would be ambiguous and silently dedupe a legitimate job.
function keyPart(name: string, value: string): string {
  if (value === '' || value.includes(':')) {
    throw new RangeError(`invalid ${name} "${value}": expected a non-empty string without ":"`);
  }
  return value;
}

function keyInt(name: string, value: number, min: number): string {
  if (!Number.isSafeInteger(value) || value < min) {
    throw new RangeError(`invalid ${name} ${String(value)}: expected an integer >= ${String(min)}`);
  }
  return String(value);
}

function validDate(value: Date): number {
  const ms = value.getTime();
  if (Number.isNaN(ms)) {
    throw new RangeError(`expected a valid Date, got ${String(value)}`);
  }
  return ms;
}

export function inboxKey(inboxEventId: string): string {
  return `inbox:${keyPart('inboxEventId', inboxEventId)}`;
}

export function timeoutKey(waitId: string): string {
  return `timeout:${keyPart('waitId', waitId)}`;
}

export function rerouteKey(waitId: string, aliasId: string): string {
  return `reroute:${keyPart('waitId', waitId)}:${keyPart('aliasId', aliasId)}`;
}

export function stepKey(runId: string, cursorSeq: number): string {
  return `step:${keyPart('runId', runId)}:${keyInt('cursorSeq', cursorSeq, 0)}`;
}

export function promptKey(waitId: string): string {
  return `prompt:${keyPart('waitId', waitId)}`;
}

export function retryKey(waitId: string, invalidCount: number): string {
  return `retry:${keyPart('waitId', waitId)}:${keyInt('invalidCount', invalidCount, 1)}`;
}

export function cancelKey(automationVersionId: string, requestId: string): string {
  return `cancel:${keyPart('automationVersionId', automationVersionId)}:${keyPart('requestId', requestId)}`;
}

// Floors through bucketStart so any instant inside a bucket yields the same key.
export function subcheckKey(accountId: string, bucket: Date): string {
  return `subcheck:${keyPart('accountId', accountId)}:${bucketStart(bucket).toISOString().slice(0, 16)}Z`;
}

export function sweepKey(day: string): string {
  if (!daySchema.safeParse(day).success) {
    throw new RangeError(`invalid day "${day}": expected a UTC date YYYY-MM-DD`);
  }
  return `sweep:${day}`;
}

export function bucketStart(now: Date): Date {
  const ms = validDate(now);
  return new Date(Math.floor(ms / BUCKET_MS) * BUCKET_MS);
}

export function utcDay(now: Date): string {
  validDate(now);
  return now.toISOString().slice(0, 10);
}
