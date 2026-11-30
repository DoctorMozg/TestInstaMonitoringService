import { describe, expect, it } from 'vitest';
import { JOB_KIND_VALUES, type JobKind } from '#db/enums';
import {
  JOB_KINDS,
  SEND_KINDS,
  isSendKind,
  DEAD_REASONS,
  KIND_SPECS,
  REMOVED_READERS,
  backoffMs,
  inboxKey,
  timeoutKey,
  rerouteKey,
  stepKey,
  promptKey,
  retryKey,
  cancelKey,
  subcheckKey,
  sweepKey,
  bucketStart,
  utcDay,
} from './kinds.ts';
import type { NewJob } from './port.ts';

const ADR_0008_ROW_10_FOLLOW_ON = 'ADR-0008 follow-on, row 10: "backoff schedule"';
const ADR_0008_ROW_10 =
  'ADR-0008 row 10: "Job kinds that do not send ... get `max_attempts` 10 and backoff `min(15 min, 5 s * 2^(attempts - 1))` with full jitter" ... "`subscription_check` gets `max_attempts` 3 with the same backoff"';
const ADR_0005_RETRY =
  'ADR-0005: "exponential backoff with full jitter via `fail`, max 5 attempts via `jobs.attempts`"';
const ADR_0001_PRIORITY =
  'ADR-0001: "Kind-to-priority map lives in `jobs/kinds.ts` with the payload schemas"';
const ADR_0001_SEND_KINDS =
  'ADR-0001: "Send kinds are exactly `execute_step`, `send_prompt` and `send_retry_prompt`"';
const ADR_0001_DEDUPE =
  'ADR-0001: "One logical intent = one key; each key carries whatever makes a legitimate second job distinct (`cursor_seq`, `invalid_count`)"';
const ADR_0001_PAYLOAD_V =
  'ADR-0001: "payloads carry `payload_v`; Zod validates at claim. A handler accepts the current and previous version."';
const ADR_0001_UNKNOWN_V =
  'ADR-0001: "24 h after it the job goes `dead` with `last_error = unknown_payload_v`"';
const ADR_0001_READER_REMOVAL =
  'ADR-0001: "A reader for `payload_v = k` is removed only when a pre-deploy query (`liveJobsOfVersion`) finds no non-terminal (`queued` or `running`) job of that kind and version"';
const ADR_0001_ENVELOPE =
  'ADR-0001: "`onDead` reads only a version-stable envelope (`run_id`, `wait_id`, `account_id`, stored outside the versioned payload body)"';
const ADR_0008_ROW_12 =
  'ADR-0008 row 12: "When the Clock enters a new UTC day it enqueues `retention_sweep` (`sweep:<day>`). When it enters a new 15-minute bucket it enqueues `subscription_check`"';

const ACCOUNT = '17841400000000000';

const VALID_BODIES: Record<JobKind, Record<string, unknown>> = {
  process_inbox: { inboxEventId: 'e1' },
  wait_timeout: { waitId: 'w1' },
  reroute_unmatched: { waitId: 'w1', aliasId: 'a1' },
  execute_step: { runId: 'r1', cursorSeq: 0 },
  send_prompt: { waitId: 'w1' },
  send_retry_prompt: { waitId: 'w1', invalidCount: 1 },
  cancel_runs: {
    automationVersionId: 'v1',
    requestId: 'q1',
    requestedAt: '2026-03-01T10:00:00.000Z',
  },
  subscription_check: { accountId: ACCOUNT },
  retention_sweep: { day: '2026-03-01' },
};

const ALL_KINDS: JobKind[] = [...JOB_KIND_VALUES];
const ATTEMPTS_1_TO_12 = Array.from({ length: 12 }, (_, i) => i + 1);

// The spec's window, written independently of the implementation.
function cap(attempts: number): number {
  return Math.min(900_000, 5_000 * 2 ** (attempts - 1));
}

function parsesV1(kind: JobKind, body: unknown): boolean | undefined {
  return KIND_SPECS[kind].bodySchemas[1]?.safeParse(body).success;
}

// One rejected call per row: `call` must throw a RangeError carrying exactly `message`.
type Rejection = { name: string; call: () => unknown; message: string };

describe(`${ADR_0008_ROW_10_FOLLOW_ON}: backoffMs`, () => {
  it.each([
    { n: 1, expected: 5000 },
    { n: 2, expected: 10000 },
    { n: 3, expected: 20000 },
    { n: 4, expected: 40000 },
    { n: 5, expected: 80000 },
    { n: 6, expected: 160000 },
    { n: 7, expected: 320000 },
    { n: 8, expected: 640000 },
    { n: 9, expected: 900000 },
    { n: 10, expected: 900000 },
    { n: 11, expected: 900000 },
    { n: 12, expected: 900000 },
  ])(
    'the window doubles from 5 s and caps at 15 min: attempt $n -> $expected ms',
    ({ n, expected }) => {
      expect(backoffMs(n, () => 1)).toBe(expected);
    },
  );

  it('the cap is first reached at attempt 9', () => {
    expect(backoffMs(8, () => 1)).toBe(640_000);
    expect(backoffMs(9, () => 1)).toBe(900_000);
  });

  it.each(ATTEMPTS_1_TO_12)(
    'attempt %i stays within [0, min(15 min, 5 s * 2^(n-1))] for injected randoms',
    (n) => {
      for (const r of [0, 0.5, 0.999999, 1]) {
        const delay = backoffMs(n, () => r);
        expect(Number.isInteger(delay)).toBe(true);
        expect(delay).toBeGreaterThanOrEqual(0);
        expect(delay).toBeLessThanOrEqual(cap(n));
      }
      expect(backoffMs(n, () => 0)).toBe(0);
    },
  );

  it('full jitter scales the window by the random value', () => {
    expect(backoffMs(1, () => 0.999999)).toBe(4999);
    expect(backoffMs(9, () => 0.999999)).toBe(899_999);
    expect(backoffMs(3, () => 0.5)).toBe(10_000);
  });

  it('the default random stays in bounds', () => {
    for (const n of ATTEMPTS_1_TO_12) {
      for (let i = 0; i < 50; i++) {
        const delay = backoffMs(n);
        expect(Number.isInteger(delay)).toBe(true);
        expect(delay).toBeGreaterThanOrEqual(0);
        expect(delay).toBeLessThanOrEqual(cap(n));
      }
    }
  });

  it('a huge attempt count stays at the cap', () => {
    expect(backoffMs(2000, () => 1)).toBe(900_000);
  });

  it.each<Rejection>([
    {
      name: 'attempts 0',
      call: () => backoffMs(0),
      message: 'invalid attempts 0: expected an integer >= 1',
    },
    {
      name: 'fractional attempts 1.5',
      call: () => backoffMs(1.5),
      message: 'invalid attempts 1.5: expected an integer >= 1',
    },
    {
      name: 'attempts NaN',
      call: () => backoffMs(Number.NaN),
      message: 'invalid attempts NaN: expected an integer >= 1',
    },
    {
      name: 'a random of 1.5',
      call: () => backoffMs(1, () => 1.5),
      message: 'random() returned 1.5: expected a value in [0, 1]',
    },
    {
      name: 'a random of -0.1',
      call: () => backoffMs(1, () => -0.1),
      message: 'random() returned -0.1: expected a value in [0, 1]',
    },
    {
      name: 'a random of NaN',
      call: () => backoffMs(1, () => Number.NaN),
      message: 'random() returned NaN: expected a value in [0, 1]',
    },
  ])('rejects $name with a RangeError naming the value', ({ call, message }) => {
    expect(call).toThrow(RangeError);
    expect(call).toThrow(message);
  });
});

describe(`${ADR_0008_ROW_10}: max_attempts of non-send kinds`, () => {
  it.each([
    'process_inbox',
    'wait_timeout',
    'reroute_unmatched',
    'cancel_runs',
    'retention_sweep',
  ] as const)('%s gets max_attempts 10', (kind) => {
    expect(KIND_SPECS[kind].maxAttempts).toBe(10);
  });

  it('subscription_check gets max_attempts 3', () => {
    expect(KIND_SPECS.subscription_check.maxAttempts).toBe(3);
  });

  it('the non-send kinds are exactly the six expected ones', () => {
    expect(ALL_KINDS.filter((k) => !isSendKind(k))).toEqual([
      'process_inbox',
      'wait_timeout',
      'reroute_unmatched',
      'cancel_runs',
      'subscription_check',
      'retention_sweep',
    ]);
  });
});

describe(`${ADR_0005_RETRY}: max_attempts of send kinds`, () => {
  it.each(['execute_step', 'send_prompt', 'send_retry_prompt'] as const)(
    '%s gets max_attempts 5',
    (kind) => {
      expect(KIND_SPECS[kind].maxAttempts).toBe(5);
    },
  );
});

describe(`${ADR_0001_PRIORITY}: priorities`, () => {
  const expectedPriority: Record<JobKind, 0 | 1 | 2 | 3> = {
    process_inbox: 0,
    wait_timeout: 1,
    reroute_unmatched: 1,
    execute_step: 2,
    send_prompt: 2,
    send_retry_prompt: 2,
    cancel_runs: 3,
    subscription_check: 3,
    retention_sweep: 3,
  };

  it.each(ALL_KINDS)('%s has the ADR priority', (kind) => {
    expect(KIND_SPECS[kind].priority).toBe(expectedPriority[kind]);
  });

  it('KIND_SPECS has exactly the kinds of the CHECK list', () => {
    expect(Object.keys(KIND_SPECS).toSorted()).toEqual(ALL_KINDS.toSorted());
    expect(JOB_KINDS).toBe(JOB_KIND_VALUES);
  });
});

describe(`${ADR_0001_SEND_KINDS}: isSendKind`, () => {
  it('is true for exactly three kinds', () => {
    const sendKinds = ['execute_step', 'send_prompt', 'send_retry_prompt'];
    expect(JOB_KINDS.filter(isSendKind)).toEqual(sendKinds);
    expect(SEND_KINDS).toEqual(sendKinds);
  });

  it('is false for an unknown, empty or differently cased kind', () => {
    expect(isSendKind('send_message')).toBe(false);
    expect(isSendKind('')).toBe(false);
    expect(isSendKind('EXECUTE_STEP')).toBe(false);
  });
});

describe(`${ADR_0001_PAYLOAD_V}: v1 body schemas`, () => {
  it.each(ALL_KINDS)('%s has v1 as its only and current version', (kind) => {
    expect(KIND_SPECS[kind].currentPayloadV).toBe(1);
    expect(Object.keys(KIND_SPECS[kind].bodySchemas)).toEqual(['1']);
  });

  it.each(ALL_KINDS)('%s v1 accepts a valid body', (kind) => {
    expect(parsesV1(kind, VALID_BODIES[kind])).toBe(true);
  });

  it.each(ALL_KINDS)('%s v1 rejects an unknown field', (kind) => {
    expect(parsesV1(kind, { ...VALID_BODIES[kind], extra: 1 })).toBe(false);
  });

  it.each(ALL_KINDS)('%s v1 rejects a missing field', (kind) => {
    expect(parsesV1(kind, {})).toBe(false);
  });

  it.each<{ kind: JobKind; override: Record<string, unknown> }>([
    { kind: 'execute_step', override: { cursorSeq: -1 } },
    { kind: 'execute_step', override: { cursorSeq: 1.5 } },
    { kind: 'send_retry_prompt', override: { invalidCount: 0 } },
    { kind: 'wait_timeout', override: { waitId: '' } },
    { kind: 'cancel_runs', override: { requestedAt: 'yesterday' } },
    // Producers send toISOString(), so an offset form is not accepted.
    { kind: 'cancel_runs', override: { requestedAt: '2026-03-01T11:00:00+01:00' } },
    { kind: 'retention_sweep', override: { day: '2026-02-30' } },
    { kind: 'retention_sweep', override: { day: '2026-3-1' } },
  ])('$kind v1 rejects the field value $override', ({ kind, override }) => {
    expect(parsesV1(kind, { ...VALID_BODIES[kind], ...override })).toBe(false);
  });
});

describe(`${ADR_0001_UNKNOWN_V}: dead reasons`, () => {
  it('lists max_attempts, unknown_payload_v and malformed_payload', () => {
    expect(DEAD_REASONS).toEqual(['max_attempts', 'unknown_payload_v', 'malformed_payload']);
  });
});

describe(`${ADR_0001_READER_REMOVAL}: removed readers`, () => {
  it('no reader is removed yet', () => {
    expect(REMOVED_READERS).toEqual([]);
  });
});

describe(`${ADR_0001_DEDUPE}: key builders`, () => {
  it('builders produce the ADR formats', () => {
    expect(inboxKey('e1')).toBe('inbox:e1');
    expect(timeoutKey('w1')).toBe('timeout:w1');
    expect(rerouteKey('w1', 'a1')).toBe('reroute:w1:a1');
    expect(stepKey('r1', 0)).toBe('step:r1:0');
    expect(stepKey('r1', 3)).toBe('step:r1:3');
    expect(promptKey('w1')).toBe('prompt:w1');
    expect(retryKey('w1', 2)).toBe('retry:w1:2');
    expect(cancelKey('v1', 'q1')).toBe('cancel:v1:q1');
    expect(subcheckKey(ACCOUNT, new Date('2026-03-01T10:00:00.000Z'))).toBe(
      'subcheck:17841400000000000:2026-03-01T10:00Z',
    );
    expect(sweepKey('2026-03-01')).toBe('sweep:2026-03-01');
  });

  it('a legitimate second job gets a distinct key', () => {
    expect(retryKey('w1', 1)).not.toBe(retryKey('w1', 2));
    expect(stepKey('r1', 0)).not.toBe(stepKey('r1', 1));
  });

  it.each<Rejection>([
    {
      name: 'an empty inboxEventId',
      call: () => inboxKey(''),
      message: 'invalid inboxEventId "": expected a non-empty string without ":"',
    },
    {
      name: 'a colon-bearing waitId',
      call: () => rerouteKey('w1:x', 'a1'),
      message: 'invalid waitId "w1:x": expected a non-empty string without ":"',
    },
    {
      name: 'an empty requestId',
      call: () => cancelKey('v1', ''),
      message: 'invalid requestId "": expected a non-empty string without ":"',
    },
    {
      name: 'a negative cursorSeq',
      call: () => stepKey('r1', -1),
      message: 'invalid cursorSeq -1: expected an integer >= 0',
    },
    {
      name: 'a fractional cursorSeq',
      call: () => stepKey('r1', 1.5),
      message: 'invalid cursorSeq 1.5: expected an integer >= 0',
    },
    {
      name: 'an invalidCount of 0',
      call: () => retryKey('w1', 0),
      message: 'invalid invalidCount 0: expected an integer >= 1',
    },
    {
      name: 'an impossible day',
      call: () => sweepKey('2026-02-30'),
      message: 'invalid day "2026-02-30": expected a UTC date YYYY-MM-DD',
    },
    {
      name: 'an unpadded day',
      call: () => sweepKey('2026-3-1'),
      message: 'invalid day "2026-3-1": expected a UTC date YYYY-MM-DD',
    },
  ])('rejects $name with a RangeError naming the value', ({ call, message }) => {
    expect(call).toThrow(RangeError);
    expect(call).toThrow(message);
  });
});

describe(`${ADR_0008_ROW_12}: UTC buckets and days`, () => {
  it.each([
    ['2026-03-01T10:14:59.999Z', '2026-03-01T10:00:00.000Z'],
    ['2026-03-01T10:15:00.000Z', '2026-03-01T10:15:00.000Z'],
    ['2026-03-01T10:00:00.000Z', '2026-03-01T10:00:00.000Z'],
    ['2026-03-01T23:59:59.999Z', '2026-03-01T23:45:00.000Z'],
  ])('bucketStart floors %s to the UTC 15-minute start %s', (input, expected) => {
    expect(bucketStart(new Date(input)).toISOString()).toBe(expected);
  });

  it('bucketStart returns a fresh instance and leaves the input alone', () => {
    const input = new Date('2026-03-01T10:14:59.999Z');
    const result = bucketStart(input);
    expect(result).not.toBe(input);
    expect(input.toISOString()).toBe('2026-03-01T10:14:59.999Z');
  });

  it.each([
    ['2026-03-01T10:14:59.999Z', 'subcheck:17841400000000000:2026-03-01T10:00Z'],
    ['2026-03-01T10:15:00.000Z', 'subcheck:17841400000000000:2026-03-01T10:15Z'],
    ['2026-03-01T05:20:00.000-05:00', 'subcheck:17841400000000000:2026-03-01T10:15Z'],
  ])('subcheckKey uses the bucket start of %s', (input, expected) => {
    expect(subcheckKey(ACCOUNT, new Date(input))).toBe(expected);
  });

  it.each([
    ['2026-03-01T23:59:59.999Z', '2026-03-01'],
    ['2026-03-02T00:00:00.000Z', '2026-03-02'],
    ['2026-03-01T23:30:00.000-05:00', '2026-03-02'],
    ['2028-02-29T12:00:00.000Z', '2028-02-29'],
  ])('utcDay of %s is the UTC calendar day %s', (input, expected) => {
    expect(utcDay(new Date(input))).toBe(expected);
  });

  it('utcDay output feeds sweepKey', () => {
    expect(sweepKey(utcDay(new Date('2026-03-01T23:59:59.999Z')))).toBe('sweep:2026-03-01');
  });

  it.each<Rejection>([
    {
      name: 'bucketStart',
      call: () => bucketStart(new Date('nope')),
      message: 'expected a valid Date, got Invalid Date',
    },
    {
      name: 'utcDay',
      call: () => utcDay(new Date('nope')),
      message: 'expected a valid Date, got Invalid Date',
    },
    {
      name: 'subcheckKey',
      call: () => subcheckKey(ACCOUNT, new Date('nope')),
      message: 'expected a valid Date, got Invalid Date',
    },
  ])('$name rejects an invalid Date with a RangeError', ({ call, message }) => {
    expect(call).toThrow(RangeError);
    expect(call).toThrow(message);
  });
});

describe(`${ADR_0001_ENVELOPE}: NewJob`, () => {
  it('a NewJob carries a versioned body beside a version-stable envelope', () => {
    const at = new Date('2026-03-01T10:00:00.000Z');
    const job: NewJob = {
      kind: 'execute_step',
      body: { runId: 'r1', cursorSeq: 0 },
      dedupeKey: stepKey('r1', 0),
      accountId: ACCOUNT,
      runAt: at,
      now: at,
      envelope: { runId: 'r1', accountId: ACCOUNT },
    };
    const spec = KIND_SPECS[job.kind];
    expect(spec.bodySchemas[spec.currentPayloadV]?.safeParse(job.body).success).toBe(true);
    expect(isSendKind(job.kind)).toBe(true);
    expect(job.dedupeKey).toBe('step:r1:0');
  });
});
