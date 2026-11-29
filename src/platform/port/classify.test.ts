import { describe, expect, expectTypeOf, it } from 'vitest';
import { classify, type ClassifyContext, type RawPlatformFailure } from './classify.ts';
import {
  ERROR_CLASSES,
  PlatformError,
  type ErrorClass,
  type PauseAction,
  type PlatformErrorInit,
  type UsageInfo,
} from './errors.ts';
import type { PlatformGateway } from './gateway.ts';

const ADR_0005_RETRYABLE =
  'ADR-0005: "`retryable` | `before_write` network errors; an unknown code on a 5xx that carries a Meta error body"';
const ADR_0005_AMBIGUOUS =
  'ADR-0005: "`ambiguous` | `after_write` network errors, 1 (incl. 1357046), 2"';
const ADR_0005_PHASE =
  'ADR-0005: "`before_write` (DNS failure, connection refused, connect timeout) or `after_write` (reset, socket hang-up, read timeout, 5xx without a Meta error body)"';
const ADR_0005_RATE =
  'ADR-0005 Confirmation: "Codes 4 and 341 pause every account ...; codes 17, 32 and 613 rate subcodes pause one"';
const ADR_0005_ABUSE =
  'ADR-0005 Confirmation: "613/2018338, an unknown 613 subcode and 368 set `paused_abuse` ... 613/1996 pauses 15 min"';
const ADR_0005_WINDOW = 'ADR-0005: "`window_closed` | 10/2534022, 10/2018278, 10/2018108"';
const ADR_0005_PERMANENT =
  'ADR-0005: "`permanent` | 551, 100/2534025, 200/2534041, 190 (also sets `reauth_required` ...), any other 4xx"';
const ADR_0005_ALREADY =
  'ADR-0005: "After an ambiguous private reply, "already replied" text takes precedence over the code class (551 and 100/2534025 are otherwise `permanent`)"';
const ADR_0005_USAGE =
  'ADR-0005: "Any `rate_limited` class or an `X-Business-Use-Case-Usage` value of 90 or more ... sets `sends_paused_until`"';
const ADR_0004_PORT =
  'ADR-0004: "`platform/port` holds the `PlatformGateway` interface and the error-class types"';

const PATTERN = /already replied/i;
const raw = (over: Partial<RawPlatformFailure> = {}): RawPlatformFailure => ({
  httpStatus: 400,
  code: null,
  subcode: null,
  message: null,
  phase: 'after_write',
  hasMetaErrorBody: true,
  usage: null,
  ...over,
});
const ctx = (over: Partial<ClassifyContext> = {}): ClassifyContext => ({
  channel: 'dm',
  retryAfterAmbiguous: false,
  alreadyRepliedPattern: PATTERN,
  ...over,
});
const PRIVATE_REPLY_RETRY = { channel: 'private_reply', retryAfterAmbiguous: true } as const;
// Values no ADR-0005 table row lists, so they must hit the default branches.
const UNKNOWN_CODE = 999999;
const UNKNOWN_SUBCODE = 424242;

type Row = [
  name: string,
  over: Partial<RawPlatformFailure>,
  context: Partial<ClassifyContext>,
  errorClass: ErrorClass,
  action: PauseAction,
];

const RETRYABLE_ROWS: Row[] = [
  [
    'before_write network error',
    { httpStatus: null, hasMetaErrorBody: false, phase: 'before_write' },
    {},
    'retryable',
    null,
  ],
  [
    'unknown code on a 5xx with a Meta body',
    { httpStatus: 500, code: UNKNOWN_CODE },
    {},
    'retryable',
    null,
  ],
  ['5xx Meta body without a code', { httpStatus: 503, code: null }, {}, 'retryable', null],
  [
    'code 10 with an unlisted subcode on a 5xx with a body',
    { httpStatus: 500, code: 10, subcode: 1 },
    {},
    'retryable',
    null,
  ],
  [
    'unknown code on a non-error status before the write falls back to phase',
    { httpStatus: 200, code: UNKNOWN_CODE, phase: 'before_write' },
    {},
    'retryable',
    null,
  ],
  [
    'code 200 with an unlisted subcode on a 5xx with a body',
    { httpStatus: 500, code: 200, subcode: UNKNOWN_SUBCODE },
    {},
    'retryable',
    null,
  ],
];

const AMBIGUOUS_ROWS: Row[] = [
  [
    'after_write network error (reset)',
    { httpStatus: null, hasMetaErrorBody: false, phase: 'after_write' },
    {},
    'ambiguous',
    null,
  ],
  ['5xx without a Meta body', { httpStatus: 502, hasMetaErrorBody: false }, {}, 'ambiguous', null],
  ['code 1', { code: 1 }, {}, 'ambiguous', null],
  ['1/1357046', { code: 1, subcode: 1357046 }, {}, 'ambiguous', null],
  ['code 2', { code: 2 }, {}, 'ambiguous', null],
  [
    'known code 1 on a 5xx with a body is not retryable',
    { httpStatus: 500, code: 1 },
    {},
    'ambiguous',
    null,
  ],
  [
    'unknown code on a non-error status falls back to phase',
    { httpStatus: 200, code: UNKNOWN_CODE },
    {},
    'ambiguous',
    null,
  ],
];

const RATE_ROWS: Row[] = [
  ['32 pauses one account', { code: 32 }, {}, 'rate_limited', 'pause_account'],
  [
    '613/2534040 rate subcode pauses one account',
    { code: 613, subcode: 2534040 },
    {},
    'rate_limited',
    'pause_account',
  ],
  ['80002 pauses one account', { code: 80002 }, {}, 'rate_limited', 'pause_account'],
  ['80006 pauses one account', { code: 80006 }, {}, 'rate_limited', 'pause_account'],
  ['17 pauses one account', { code: 17 }, {}, 'rate_limited', 'pause_account'],
  ['4 pauses every account', { code: 4 }, {}, 'rate_limited', 'pause_app'],
  ['341 pauses every account', { code: 341 }, {}, 'rate_limited', 'pause_app'],
];

const ABUSE_ROWS: Row[] = [
  ['613/2018338', { code: 613, subcode: 2018338 }, {}, 'abuse_warning', 'paused_abuse'],
  [
    'unknown 613 subcode',
    { code: 613, subcode: UNKNOWN_SUBCODE },
    {},
    'abuse_warning',
    'paused_abuse',
  ],
  ['613 with no subcode', { code: 613, subcode: null }, {}, 'abuse_warning', 'paused_abuse'],
  ['368', { code: 368 }, {}, 'abuse_warning', 'paused_abuse'],
  ['613/1996 pauses 15 min', { code: 613, subcode: 1996 }, {}, 'abuse_warning', 'pause_1996'],
];

const WINDOW_ROWS: Row[] = [
  ['10/2534022', { code: 10, subcode: 2534022 }, {}, 'window_closed', null],
  ['10/2018278', { code: 10, subcode: 2018278 }, {}, 'window_closed', null],
  ['10/2018108', { code: 10, subcode: 2018108 }, {}, 'window_closed', null],
];

const PERMANENT_ROWS: Row[] = [
  ['551', { code: 551 }, {}, 'permanent', null],
  ['100/2534025', { code: 100, subcode: 2534025 }, {}, 'permanent', null],
  ['200/2534041', { code: 200, subcode: 2534041 }, {}, 'permanent', null],
  ['190 sets reauth_required', { code: 190 }, {}, 'permanent', 'reauth_required'],
  ['unknown code on a 4xx', { httpStatus: 400, code: UNKNOWN_CODE }, {}, 'permanent', null],
  ['4xx without a Meta body', { httpStatus: 404, hasMetaErrorBody: false }, {}, 'permanent', null],
  ['code 10 with an unlisted subcode on a 4xx', { code: 10, subcode: 1 }, {}, 'permanent', null],
  ['code 100 with no subcode on a 4xx', { code: 100, subcode: null }, {}, 'permanent', null],
  [
    'code 200 with an unlisted subcode on a 4xx',
    { code: 200, subcode: UNKNOWN_SUBCODE },
    {},
    'permanent',
    null,
  ],
  [
    '4xx with a Meta body and no code',
    { httpStatus: 400, code: null, hasMetaErrorBody: true },
    {},
    'permanent',
    null,
  ],
  [
    'known code wins over the phase fallback',
    { httpStatus: null, code: 190, phase: 'before_write' },
    {},
    'permanent',
    'reauth_required',
  ],
];

const ALREADY_ROWS: Row[] = [
  [
    '10900 on a private-reply retry is already_done',
    { code: 10900, message: 'Already replied' },
    PRIVATE_REPLY_RETRY,
    'already_done',
    null,
  ],
  [
    '10900 on a private-reply retry is already_done without a message',
    { code: 10900, message: null },
    PRIVATE_REPLY_RETRY,
    'already_done',
    null,
  ],
  [
    '551 with already-replied text on a private-reply retry is already_done',
    { code: 551, message: 'User already replied to this comment' },
    PRIVATE_REPLY_RETRY,
    'already_done',
    null,
  ],
  [
    '100/2534025 with already-replied text on a private-reply retry is already_done',
    { code: 100, subcode: 2534025, message: 'already replied' },
    PRIVATE_REPLY_RETRY,
    'already_done',
    null,
  ],
  [
    '551 on a retry without matching text stays permanent',
    { code: 551, message: 'Unavailable' },
    PRIVATE_REPLY_RETRY,
    'permanent',
    null,
  ],
  [
    '551 on a retry with a null message stays permanent',
    { code: 551, message: null },
    PRIVATE_REPLY_RETRY,
    'permanent',
    null,
  ],
  [
    '100/2534025 on a retry without matching text stays permanent',
    { code: 100, subcode: 2534025, message: 'Unavailable' },
    PRIVATE_REPLY_RETRY,
    'permanent',
    null,
  ],
  [
    '100/2534025 with matching text, not after an ambiguous attempt, stays permanent',
    { code: 100, subcode: 2534025, message: 'already replied' },
    { channel: 'private_reply', retryAfterAmbiguous: false },
    'permanent',
    null,
  ],
  [
    '551 with matching text, not after an ambiguous attempt, stays permanent',
    { code: 551, message: 'already replied' },
    { channel: 'private_reply', retryAfterAmbiguous: false },
    'permanent',
    null,
  ],
  [
    '10900, not after an ambiguous attempt, is not already_done',
    { code: 10900 },
    { channel: 'private_reply', retryAfterAmbiguous: false },
    'permanent',
    null,
  ],
  [
    '551 with matching text on a dm retry stays permanent',
    { code: 551, message: 'already replied' },
    { channel: 'dm', retryAfterAmbiguous: true },
    'permanent',
    null,
  ],
  [
    '10900 on a public_reply retry is not already_done',
    { code: 10900 },
    { channel: 'public_reply', retryAfterAmbiguous: true },
    'permanent',
    null,
  ],
  [
    'matching text with another code keeps the code class',
    { code: 368, message: 'already replied' },
    PRIVATE_REPLY_RETRY,
    'abuse_warning',
    'paused_abuse',
  ],
  [
    '100 with another subcode and matching text stays permanent',
    { code: 100, subcode: 33, message: 'already replied' },
    PRIVATE_REPLY_RETRY,
    'permanent',
    null,
  ],
];

describe(`${ADR_0005_RETRYABLE}; ${ADR_0005_PHASE}: classify`, () => {
  it.each<Row>(RETRYABLE_ROWS)('%s', (_name, over, context, errorClass, action) => {
    expect(classify(raw(over), ctx(context))).toMatchObject({ errorClass, action });
  });
});

describe(`${ADR_0005_AMBIGUOUS}; ${ADR_0005_PHASE}: classify`, () => {
  it.each<Row>(AMBIGUOUS_ROWS)('%s', (_name, over, context, errorClass, action) => {
    expect(classify(raw(over), ctx(context))).toMatchObject({ errorClass, action });
  });
});

describe(`${ADR_0005_RATE}: classify`, () => {
  it.each<Row>(RATE_ROWS)('%s', (_name, over, context, errorClass, action) => {
    expect(classify(raw(over), ctx(context))).toMatchObject({ errorClass, action });
  });
});

describe(`${ADR_0005_ABUSE}: classify`, () => {
  it.each<Row>(ABUSE_ROWS)('%s', (_name, over, context, errorClass, action) => {
    expect(classify(raw(over), ctx(context))).toMatchObject({ errorClass, action });
  });
});

describe(`${ADR_0005_WINDOW}: classify`, () => {
  it.each<Row>(WINDOW_ROWS)('%s', (_name, over, context, errorClass, action) => {
    expect(classify(raw(over), ctx(context))).toMatchObject({ errorClass, action });
  });
});

describe(`${ADR_0005_PERMANENT}: classify`, () => {
  it.each<Row>(PERMANENT_ROWS)('%s', (_name, over, context, errorClass, action) => {
    expect(classify(raw(over), ctx(context))).toMatchObject({ errorClass, action });
  });
});

describe(`${ADR_0005_ALREADY}: classify`, () => {
  it.each<Row>(ALREADY_ROWS)('%s', (_name, over, context, errorClass, action) => {
    expect(classify(raw(over), ctx(context))).toMatchObject({ errorClass, action });
  });

  it('a g-flagged pattern gives the same answer on every call and keeps its lastIndex', () => {
    const g = /already replied/gi;
    const failure = raw({ code: 551, message: 'already replied' });
    const context = ctx({ ...PRIVATE_REPLY_RETRY, alreadyRepliedPattern: g });

    expect(classify(failure, context).errorClass).toBe('already_done');
    expect(classify(failure, context).errorClass).toBe('already_done');
    expect(g.lastIndex).toBe(0);

    g.lastIndex = 5;
    expect(classify(failure, context).errorClass).toBe('already_done');
    expect(g.lastIndex).toBe(5);
  });
});

describe(`${ADR_0005_USAGE}: classify`, () => {
  it('passes usage through by reference on known-code, transport and already_done branches', () => {
    const usage: UsageInfo = { maxPercent: 95, regainAccessMs: 60_000 };
    const cases: [RawPlatformFailure, ClassifyContext][] = [
      [raw({ code: 551, usage }), ctx()],
      [raw({ code: 613, subcode: 2018338, usage }), ctx()],
      [raw({ httpStatus: null, hasMetaErrorBody: false, phase: 'before_write', usage }), ctx()],
      [raw({ code: 10900, usage }), ctx(PRIVATE_REPLY_RETRY)],
    ];

    for (const [failure, context] of cases) {
      expect(classify(failure, context).usage).toBe(usage);
    }
    expect(classify(raw({ code: 10900, usage }), ctx(PRIVATE_REPLY_RETRY)).errorClass).toBe(
      'already_done',
    );
  });

  it('types usage on every gateway send result the same as the usage classify passes through', () => {
    expectTypeOf<
      Awaited<ReturnType<PlatformGateway['replyToComment']>>['usage']
    >().toEqualTypeOf<UsageInfo | null>();
    expectTypeOf<
      Awaited<ReturnType<PlatformGateway['sendPrivateReply']>>['usage']
    >().toEqualTypeOf<UsageInfo | null>();
    expectTypeOf<
      Awaited<ReturnType<PlatformGateway['sendMessage']>>['usage']
    >().toEqualTypeOf<UsageInfo | null>();
    expectTypeOf<RawPlatformFailure['usage']>().toEqualTypeOf<UsageInfo | null>();

    const sendUsage: Awaited<ReturnType<PlatformGateway['sendMessage']>>['usage'] = {
      maxPercent: 91,
      regainAccessMs: 0,
    };
    expect(classify(raw({ httpStatus: 503, usage: sendUsage }), ctx()).usage).toBe(sendUsage);
  });

  it('reports a null usage as null', () => {
    expect(classify(raw({ code: 32, usage: null }), ctx()).usage).toBeNull();
  });

  it('passes usage below the threshold through unchanged; the engine applies the threshold', () => {
    const usage: UsageInfo = { maxPercent: 40, regainAccessMs: null };
    expect(classify(raw({ code: 2, usage }), ctx()).usage).toBe(usage);
  });
});

describe(`${ADR_0004_PORT}: PlatformError`, () => {
  it('classify copies code, subcode, phase and httpStatus from the raw failure', () => {
    const err = classify(
      raw({ httpStatus: 503, code: 613, subcode: 2018338, phase: 'before_write' }),
      ctx(),
    );
    expect(err).toMatchObject({
      code: 613,
      subcode: 2018338,
      phase: 'before_write',
      httpStatus: 503,
      errorClass: 'abuse_warning',
      action: 'paused_abuse',
    });
  });

  it('classify keeps null fields of a network failure null', () => {
    const err = classify(
      raw({
        httpStatus: null,
        code: null,
        subcode: null,
        phase: 'before_write',
        hasMetaErrorBody: false,
      }),
      ctx(),
    );
    expect(err).toMatchObject({
      code: null,
      subcode: null,
      phase: 'before_write',
      httpStatus: null,
    });
  });

  it('classify returns a PlatformError whose message names the class and code', () => {
    const err = classify(raw({ code: 613, subcode: 2018338 }), ctx());
    expect(err).toBeInstanceOf(PlatformError);
    expect(err).toBeInstanceOf(Error);
    expect(err.name).toBe('PlatformError');
    expect(err.message).toContain('abuse_warning');
    expect(err.message).toContain('613');
  });

  it('the constructor stores every contract field and puts the Meta message in the error message', () => {
    const init: PlatformErrorInit = {
      errorClass: 'rate_limited',
      code: 4,
      subcode: null,
      phase: 'after_write',
      httpStatus: 400,
      action: 'pause_app',
      usage: null,
      metaMessage: 'Application request limit reached',
    };
    const err = new PlatformError(init);
    expect(err).toMatchObject({
      errorClass: init.errorClass,
      code: init.code,
      subcode: init.subcode,
      phase: init.phase,
      httpStatus: init.httpStatus,
      action: init.action,
      usage: init.usage,
    });
    expect(err.message).toContain('rate_limited');
    expect(err.message).toContain('Application request limit reached');
  });

  it('classify maps every swept input to a known class and never produces expired', () => {
    const codes = [null, 1, 10, 100, 190, 551, 613, 10900, UNKNOWN_CODE];
    const failures: RawPlatformFailure[] = [null, 200, 400, 500].flatMap((httpStatus) =>
      codes.flatMap((code) =>
        [null, 2534025, 1996].flatMap((subcode) =>
          (['before_write', 'after_write'] as const).flatMap((phase) =>
            [true, false].flatMap((hasMetaErrorBody) =>
              [null, 'already replied'].map((message) =>
                raw({ httpStatus, code, subcode, phase, hasMetaErrorBody, message }),
              ),
            ),
          ),
        ),
      ),
    );
    const contexts: ClassifyContext[] = (['private_reply', 'dm'] as const).flatMap((channel) =>
      [true, false].map((retryAfterAmbiguous) => ctx({ channel, retryAfterAmbiguous })),
    );

    const unexpected = failures.flatMap((failure) =>
      contexts
        .map((context) => ({ failure, context, errorClass: classify(failure, context).errorClass }))
        .filter(
          ({ errorClass }) => errorClass === 'expired' || !ERROR_CLASSES.includes(errorClass),
        ),
    );
    expect(failures.length * contexts.length).toBe(4 * 9 * 3 * 2 * 2 * 2 * 4);
    expect(unexpected).toEqual([]);
  });
});
