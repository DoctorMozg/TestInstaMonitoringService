import { describe, expect, it } from 'vitest';
import {
  ERROR_CLASSES,
  PlatformError,
  type ErrorClass,
  type ErrorPhase,
  type PauseAction,
  type UsageInfo,
} from '#platform/port/errors';
import { FakeClock } from '../../../tests/support/fake-clock.ts';
import {
  createFakePlatform,
  type FakeEcho,
  type FakeMethod,
  type FakePlatform,
  type FakePlatformOptions,
} from './fake-platform.ts';
import {
  abuse1996,
  abuse613,
  alreadyReplied,
  beforeWrite,
  code,
  code1357046,
  code2,
  code2534025,
  code2534041,
  code551,
  policyBlock368,
  rateLimit,
  rateLimit613,
  readError,
  reauth190,
  resetAfterSend,
  serverError,
  success,
  timeoutAfterSend,
  unknown4xx,
  unknown613,
  unknownCodeOn5xx,
  usage,
  usageAbove90,
  usageAt90,
  windowClosed,
  type FakeOutcome,
} from './scenarios.ts';

const ADR_0005_CONFIRMATION =
  'ADR-0005 Confirmation: "Contract tests with a fake platform that can succeed, time out after sending, reset after sending, return 1/1357046, return each error class, and emit or withhold echoes."';
const ADR_0005_STALL = 'ADR-0005 Confirmation: "Crash and stall tests per send."';
const ADR_0005_RESET =
  'ADR-0005 Confirmation: "A connection reset after write is ambiguous; a connection refused is retried."';
const ADR_0005_CODE_1_2 =
  'ADR-0005 Confirmation: "A `send_message` failing with code 1 or 2 reconciles its latest attempt before sending again."';
const ADR_0005_NO_ECHO =
  'ADR-0005 Confirmation: "An ambiguous `send_message` with no echo is sent at most twice in total"';
const ADR_0005_ECHO_WINDOW =
  'ADR-0005: "The reconcile read selects rows filtered by `sent_at >= started_at - 5 s`, so an echo that arrived before the job ran counts."';
const ADR_0005_REPLY_PAGES =
  'ADR-0005 Confirmation: "A reply read pages through all pages and tolerates `timestamp` within the skew margin."';
const ADR_0005_TOP_LEVEL =
  'ADR-0005 Confirmation: "The reply read targets the top-level comment when the trigger was itself a reply."';
const ADR_0005_READ_ERROR =
  'ADR-0005 Confirmation: "`reply_comment` with no reply evidence is not retried and ends `unknown`; a read error retries the read only"';
const ADR_0005_WINDOW_GUARD =
  'ADR-0005 Confirmation: "A window guard failure writes a `failed` attempt row with `expired` or `window_closed` and makes no Meta call."';
const ADR_0005_ALREADY =
  'ADR-0005: "After an ambiguous private reply, "already replied" text takes precedence over the code class (551 and 100/2534025 are otherwise `permanent`)"';
const ADR_0005_USAGE =
  'ADR-0005: "Any `rate_limited` class or an `X-Business-Use-Case-Usage` value of 90 or more (the maximum of the three percentages) sets `sends_paused_until` (`estimated_time_to_regain_access` when present, else 5 min)."';
const ADR_0004_SUBSCRIPTION =
  'ADR-0004: "It calls the platform port\'s `getSubscribedApps` and, when the subscription is missing, `subscribe` (real and fake adapter)."';

const START = new Date(Date.UTC(2026, 10, 30, 12));
const SYNTHETIC_START_MS = Date.UTC(2026, 0, 1);
const ACCOUNT = 'ig-account-1';
const LEAD = 'igsid-lead-1';
const COMMENT = 'comment-top-1';
const COMMENT_TEXT = 'pricing?';
const TEXT = 'Here is the link';
const OTHER_ACCOUNT = 'ig-account-2';
const OTHER_LEAD = 'igsid-lead-2';
const STRANGER = 'igsid-stranger';
const SCRIPTED_RECIPIENT = 'igsid-scripted';
const UNSEEDED_COMMENT = 'comment-unknown';
const UNSEEDED_COMMENT_2 = 'comment-unknown-2';
const OTHER_COMMENT = 'comment-other';
const REPLY_COMMENT = 'comment-reply-1';
// Values no ADR-0005 table row lists; the scenario builders use them for the default branches.
const UNKNOWN_CODE = 999999;
const UNKNOWN_613_SUBCODE = 424242;

function setup(opts: FakePlatformOptions = {}) {
  const clock = new FakeClock(START);
  const fake = createFakePlatform({ clock, ...opts });
  const echoes: FakeEcho[] = [];
  fake.onEcho((e) => {
    echoes.push(e);
  });
  fake.comments.add({ id: COMMENT, authorId: LEAD, text: COMMENT_TEXT });
  return { clock, fake, echoes, signal: new AbortController().signal };
}

const dm = (fake: FakePlatform, signal: AbortSignal, recipientIgsid = LEAD) =>
  fake.gateway.sendMessage({ accountId: ACCOUNT, recipientIgsid, text: TEXT }, signal);
const reply = (fake: FakePlatform, signal: AbortSignal, commentId = COMMENT) =>
  fake.gateway.replyToComment({ accountId: ACCOUNT, commentId, text: TEXT }, signal);
const privateReply = (
  fake: FakePlatform,
  signal: AbortSignal,
  retryAfterAmbiguous = false,
  commentId = COMMENT,
) =>
  fake.gateway.sendPrivateReply(
    { accountId: ACCOUNT, commentId, text: TEXT, retryAfterAmbiguous },
    signal,
  );
const readReplies = (fake: FakePlatform, signal: AbortSignal, commentId = COMMENT) =>
  fake.gateway.listCommentReplies({ accountId: ACCOUNT, commentId }, signal);
const subscribedApps = (fake: FakePlatform, signal: AbortSignal, accountId = ACCOUNT) =>
  fake.gateway.getSubscribedApps({ accountId }, signal);
const subscribe = (fake: FakePlatform, signal: AbortSignal, fields: string[]) =>
  fake.gateway.subscribe({ accountId: ACCOUNT, fields }, signal);

type WriteMethod = 'replyToComment' | 'sendPrivateReply' | 'sendMessage';
const WRITE_METHODS: readonly WriteMethod[] = ['replyToComment', 'sendPrivateReply', 'sendMessage'];
const SENDS: Record<
  WriteMethod,
  (fake: FakePlatform, signal: AbortSignal, retryAfterAmbiguous: boolean) => Promise<unknown>
> = {
  replyToComment: (fake, signal) => reply(fake, signal),
  sendPrivateReply: (fake, signal, retryAfterAmbiguous) =>
    privateReply(fake, signal, retryAfterAmbiguous),
  sendMessage: (fake, signal) => dm(fake, signal),
};
const CALLS: Record<FakeMethod, (fake: FakePlatform, signal: AbortSignal) => Promise<unknown>> = {
  replyToComment: (fake, signal) => reply(fake, signal),
  sendPrivateReply: (fake, signal) => privateReply(fake, signal),
  sendMessage: (fake, signal) => dm(fake, signal),
  listCommentReplies: (fake, signal) => readReplies(fake, signal),
  getSubscribedApps: (fake, signal) => subscribedApps(fake, signal),
  subscribe: (fake, signal) => subscribe(fake, signal, ['comments']),
};

const tick = (): Promise<void> =>
  new Promise((resolve) => {
    setImmediate(resolve);
  });
const echoOf = (mid: string, sentAt: Date, recipientIgsid = LEAD): FakeEcho => ({
  mid,
  accountId: ACCOUNT,
  recipientIgsid,
  text: TEXT,
  sentAt,
});
const at = (offsetMs: number): Date => new Date(START.getTime() + offsetMs);

// Resolves with the rejection reason; a call that resolves fails the test.
const rejectionOf = (p: Promise<unknown>): Promise<unknown> =>
  p.then(
    (value) => {
      throw new Error(`expected a rejection, got ${JSON.stringify(value)}`);
    },
    (error: unknown) => error,
  );

// Returns what fn throws; a call that returns fails the test.
function thrownBy(fn: () => unknown): unknown {
  try {
    fn();
  } catch (error: unknown) {
    return error;
  }
  throw new Error('expected a throw, got a return');
}

// Asserts p is still unsettled after two macrotask turns, without leaving a rejection unhandled.
async function expectPending(p: Promise<unknown>): Promise<void> {
  let settled = false;
  void p.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await tick();
  await tick();
  expect(settled).toBe(false);
}

// Seeds replies reply-1..n under COMMENT, timestamps START + i s, and returns what a read must see.
function seedReplies(fake: FakePlatform, count: number) {
  return Array.from({ length: count }, (_, i) => {
    const n = String(i + 1);
    const seed = {
      id: `reply-${n}`,
      authorId: `u${n}`,
      text: `reply ${n}`,
      parentId: COMMENT,
      timestamp: at((i + 1) * 1_000),
    };
    fake.comments.add(seed);
    return {
      id: seed.id,
      fromId: seed.authorId,
      text: seed.text,
      timestamp: seed.timestamp,
      parentId: COMMENT,
    };
  });
}

describe(`${ADR_0005_CONFIRMATION}: succeed`, () => {
  it('succeeds with generated ids when nothing is scripted', async () => {
    const { fake, signal } = setup();

    await expect(dm(fake, signal)).resolves.toEqual({ messageId: 'fake-mid-1', usage: null });
    await expect(reply(fake, signal)).resolves.toEqual({
      commentId: 'fake-comment-1',
      usage: null,
    });
    await expect(privateReply(fake, signal)).resolves.toEqual({
      messageId: 'fake-mid-2',
      recipientId: LEAD,
      usage: null,
    });
  });

  it('records every call with method, input and time order', async () => {
    const { clock, fake, signal } = setup();
    const fields = ['comments'];

    await dm(fake, signal);
    clock.advance(1_000);
    await subscribe(fake, signal, fields);
    fields.push('x');

    expect(fake.calls).toEqual([
      {
        seq: 1,
        method: 'sendMessage',
        input: { accountId: ACCOUNT, recipientIgsid: LEAD, text: TEXT },
        at: START,
        pages: null,
      },
      {
        seq: 2,
        method: 'subscribe',
        input: { accountId: ACCOUNT, fields: ['comments'] },
        at: at(1_000),
        pages: null,
      },
    ]);
  });

  it('consumes scripted outcomes in order per method, then falls back to success', async () => {
    const { fake, signal } = setup();
    fake.script('sendMessage', code2(), success());

    await expect(dm(fake, signal)).rejects.toMatchObject({ errorClass: 'ambiguous', code: 2 });
    // A failure that did not land consumes no id.
    await expect(dm(fake, signal)).resolves.toMatchObject({ messageId: 'fake-mid-1' });
    await expect(dm(fake, signal)).resolves.toMatchObject({ messageId: 'fake-mid-2' });
    await expect(reply(fake, signal)).resolves.toMatchObject({ commentId: 'fake-comment-1' });
  });

  it('a scripted recipientId overrides the comment author', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendPrivateReply', success({ recipientId: SCRIPTED_RECIPIENT }));

    await expect(privateReply(fake, signal)).resolves.toMatchObject({
      recipientId: SCRIPTED_RECIPIENT,
    });
    expect(echoes).toEqual([echoOf('fake-mid-1', START, SCRIPTED_RECIPIENT)]);
  });

  it('a DM echo carries the input recipient, not a comment author', async () => {
    const { fake, echoes, signal } = setup();

    await dm(fake, signal, STRANGER);

    expect(echoes).toEqual([echoOf('fake-mid-1', START, STRANGER)]);
  });

  it('a private reply to an unseeded comment succeeds with a generated recipient, stable per comment', async () => {
    const { fake, echoes, signal } = setup();

    const results = [
      await privateReply(fake, signal, false, UNSEEDED_COMMENT),
      await privateReply(fake, signal, false, UNSEEDED_COMMENT),
      await privateReply(fake, signal, false, UNSEEDED_COMMENT_2),
    ];

    expect(results).toEqual([
      { messageId: 'fake-mid-1', recipientId: 'fake-igsid-1', usage: null },
      { messageId: 'fake-mid-2', recipientId: 'fake-igsid-1', usage: null },
      { messageId: 'fake-mid-3', recipientId: 'fake-igsid-2', usage: null },
    ]);
    expect(echoes.map((e) => e.recipientIgsid)).toEqual([
      'fake-igsid-1',
      'fake-igsid-1',
      'fake-igsid-2',
    ]);
    expect(fake.comments.get(UNSEEDED_COMMENT)).toBeUndefined();
  });

  it('without a clock, times come from a fixed synthetic clock that moves forward', async () => {
    const fake = createFakePlatform();
    const signal = new AbortController().signal;

    await dm(fake, signal);
    await dm(fake, signal);

    expect(fake.calls.map((c) => c.at.getTime())).toEqual([
      SYNTHETIC_START_MS,
      SYNTHETIC_START_MS + 1_000,
    ]);
  });
});

describe(`${ADR_0005_CONFIRMATION}; ${ADR_0005_RESET}: time out and reset after sending`, () => {
  const AFTER_WRITE_AMBIGUOUS = {
    errorClass: 'ambiguous',
    phase: 'after_write',
    httpStatus: null,
    code: null,
    action: null,
  };

  it('a timeout after a landed DM is ambiguous and the echo arrives', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendMessage', timeoutAfterSend({ landed: true }));

    const error = await rejectionOf(dm(fake, signal));

    expect(error).toBeInstanceOf(PlatformError);
    expect(error).toMatchObject(AFTER_WRITE_AMBIGUOUS);
    expect(echoes).toEqual([echoOf('fake-mid-1', START)]);
  });

  it('a timeout before the DM landed is ambiguous with no echo', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendMessage', timeoutAfterSend({ landed: false }));

    await expect(dm(fake, signal)).rejects.toMatchObject(AFTER_WRITE_AMBIGUOUS);
    expect(echoes).toEqual([]);
    await expect(dm(fake, signal)).resolves.toMatchObject({ messageId: 'fake-mid-1' });
  });

  it.each<[landed: boolean, replies: unknown[]]>([
    [
      true,
      [{ id: 'fake-comment-1', fromId: ACCOUNT, text: TEXT, timestamp: START, parentId: COMMENT }],
    ],
    [false, []],
  ])(
    'a timeout after a comment reply (landed: %s) leaves exactly the landed reply readable',
    async (landed, replies) => {
      const { fake, signal } = setup();
      fake.script('replyToComment', timeoutAfterSend({ landed }));

      await expect(reply(fake, signal)).rejects.toMatchObject(AFTER_WRITE_AMBIGUOUS);
      await expect(readReplies(fake, signal)).resolves.toEqual(replies);
    },
  );

  it.each([true, false])('a reset after a send (landed: %s) is ambiguous', async (landed) => {
    const { fake, echoes, signal } = setup();
    fake.script('sendMessage', resetAfterSend({ landed }));

    const error = await rejectionOf(dm(fake, signal));

    expect(error).toMatchObject({ errorClass: 'ambiguous', phase: 'after_write' });
    expect(error).toHaveProperty('message', expect.stringContaining('reset'));
    expect(echoes).toHaveLength(landed ? 1 : 0);
  });

  it.each(['refused', 'dns', 'connect_timeout'] as const)(
    'a connection failure before the write (%s) is retried',
    async (cause) => {
      const { fake, echoes, signal } = setup();
      fake.script('sendMessage', beforeWrite(cause));
      fake.script('replyToComment', beforeWrite(cause));
      const retryable = { errorClass: 'retryable', phase: 'before_write', httpStatus: null };

      await expect(dm(fake, signal)).rejects.toMatchObject(retryable);
      await expect(reply(fake, signal)).rejects.toMatchObject(retryable);
      expect(echoes).toEqual([]);
      expect(fake.comments.repliesOf(COMMENT)).toEqual([]);
    },
  );

  it('a timeout after a landed DM can deliver its echo late', async () => {
    const { clock, fake, echoes, signal } = setup();
    fake.script('sendMessage', timeoutAfterSend({ landed: true, echo: { delayMs: 90_000 } }));

    await expect(dm(fake, signal)).rejects.toMatchObject({
      errorClass: 'ambiguous',
      phase: 'after_write',
    });
    expect(echoes).toEqual([]);

    clock.advance(90_000);
    expect(fake.flushEchoes()).toBe(1);
    // sentAt stays the send time, not the flush time.
    expect(echoes).toEqual([echoOf('fake-mid-1', START)]);
  });

  it('a landed ambiguous private reply can withhold its echo', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendPrivateReply', code1357046({ landed: true, echo: 'withhold' }));

    await expect(privateReply(fake, signal)).rejects.toMatchObject({
      errorClass: 'ambiguous',
      code: 1,
      subcode: 1357046,
    });
    expect(fake.flushEchoes()).toBe(0);
    expect(echoes).toEqual([]);
    // The landed write consumed fake-mid-1.
    await expect(dm(fake, signal)).resolves.toMatchObject({ messageId: 'fake-mid-2' });
  });

  it('a landed private reply timeout emits its echo to the comment author by default', async () => {
    const { fake, echoes, signal } = setup();
    fake.comments.add({ id: OTHER_COMMENT, authorId: OTHER_LEAD, text: COMMENT_TEXT });
    fake.script('sendPrivateReply', timeoutAfterSend({ landed: true }));

    await expect(privateReply(fake, signal, false, OTHER_COMMENT)).rejects.toMatchObject(
      AFTER_WRITE_AMBIGUOUS,
    );
    expect(echoes).toEqual([echoOf('fake-mid-1', START, OTHER_LEAD)]);
  });
});

describe(`${ADR_0005_CODE_1_2}: return 1/1357046 and 2`, () => {
  it('1/1357046 is ambiguous and can hide a landed DM', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendMessage', code1357046(), code1357046({ landed: true }));
    const expected = {
      errorClass: 'ambiguous',
      code: 1,
      subcode: 1357046,
      phase: 'after_write',
      httpStatus: 400,
    };

    await expect(dm(fake, signal)).rejects.toMatchObject(expected);
    expect(echoes).toHaveLength(0);
    await expect(dm(fake, signal)).rejects.toMatchObject(expected);
    expect(echoes).toEqual([echoOf('fake-mid-1', START)]);
  });

  it('code 2 is ambiguous and can hide a landed reply', async () => {
    const { fake, signal } = setup();
    fake.script('replyToComment', code2({ landed: true }));

    await expect(reply(fake, signal)).rejects.toMatchObject({
      errorClass: 'ambiguous',
      code: 2,
      subcode: null,
    });
    expect(fake.comments.repliesOf(COMMENT)).toEqual([
      { id: 'fake-comment-1', authorId: ACCOUNT, text: TEXT, parentId: COMMENT, timestamp: START },
    ]);
  });
});

interface ErrorRow {
  name: string;
  outcome: () => FakeOutcome;
  errorClass: ErrorClass;
  action: PauseAction;
  code: number | null;
  subcode: number | null;
  method?: WriteMethod;
  retryAfterAmbiguous?: boolean;
}

// One row per ADR-0005 error table row, sent as a DM unless the row says otherwise.
const ERROR_ROWS: ErrorRow[] = [
  {
    name: 'before_write network error',
    outcome: () => beforeWrite('dns'),
    errorClass: 'retryable',
    action: null,
    code: null,
    subcode: null,
  },
  {
    name: '5xx with a Meta body',
    outcome: () => serverError({ withMetaBody: true }),
    errorClass: 'retryable',
    action: null,
    code: null,
    subcode: null,
  },
  {
    name: 'unknown code on a 5xx with a body',
    outcome: () => unknownCodeOn5xx(),
    errorClass: 'retryable',
    action: null,
    code: UNKNOWN_CODE,
    subcode: null,
  },
  {
    name: 'timeout after send',
    outcome: () => timeoutAfterSend({ landed: false }),
    errorClass: 'ambiguous',
    action: null,
    code: null,
    subcode: null,
  },
  {
    name: 'reset after send',
    outcome: () => resetAfterSend({ landed: false }),
    errorClass: 'ambiguous',
    action: null,
    code: null,
    subcode: null,
  },
  {
    name: '5xx without a Meta body',
    outcome: () => serverError({ withMetaBody: false }),
    errorClass: 'ambiguous',
    action: null,
    code: null,
    subcode: null,
  },
  {
    name: '1/1357046',
    outcome: () => code1357046(),
    errorClass: 'ambiguous',
    action: null,
    code: 1,
    subcode: 1357046,
  },
  {
    name: '2',
    outcome: () => code2(),
    errorClass: 'ambiguous',
    action: null,
    code: 2,
    subcode: null,
  },
  {
    name: '32',
    outcome: () => rateLimit(32),
    errorClass: 'rate_limited',
    action: 'pause_account',
    code: 32,
    subcode: null,
  },
  {
    name: '17',
    outcome: () => rateLimit(17),
    errorClass: 'rate_limited',
    action: 'pause_account',
    code: 17,
    subcode: null,
  },
  {
    name: '80002',
    outcome: () => rateLimit(80002),
    errorClass: 'rate_limited',
    action: 'pause_account',
    code: 80002,
    subcode: null,
  },
  {
    name: '80006',
    outcome: () => rateLimit(80006),
    errorClass: 'rate_limited',
    action: 'pause_account',
    code: 80006,
    subcode: null,
  },
  {
    name: '613 rate subcode',
    outcome: () => rateLimit613(),
    errorClass: 'rate_limited',
    action: 'pause_account',
    code: 613,
    subcode: 2534040,
  },
  {
    name: '4',
    outcome: () => rateLimit(4),
    errorClass: 'rate_limited',
    action: 'pause_app',
    code: 4,
    subcode: null,
  },
  {
    name: '341',
    outcome: () => rateLimit(341),
    errorClass: 'rate_limited',
    action: 'pause_app',
    code: 341,
    subcode: null,
  },
  {
    name: '613/2018338',
    outcome: () => abuse613(),
    errorClass: 'abuse_warning',
    action: 'paused_abuse',
    code: 613,
    subcode: 2018338,
  },
  {
    name: 'unknown 613 subcode',
    outcome: () => unknown613(),
    errorClass: 'abuse_warning',
    action: 'paused_abuse',
    code: 613,
    subcode: UNKNOWN_613_SUBCODE,
  },
  {
    name: '368',
    outcome: () => policyBlock368(),
    errorClass: 'abuse_warning',
    action: 'paused_abuse',
    code: 368,
    subcode: null,
  },
  {
    name: '613/1996',
    outcome: () => abuse1996(),
    errorClass: 'abuse_warning',
    action: 'pause_1996',
    code: 613,
    subcode: 1996,
  },
  {
    name: '10/2534022',
    outcome: () => windowClosed(2534022),
    errorClass: 'window_closed',
    action: null,
    code: 10,
    subcode: 2534022,
  },
  {
    name: '10/2018278',
    outcome: () => windowClosed(2018278),
    errorClass: 'window_closed',
    action: null,
    code: 10,
    subcode: 2018278,
  },
  {
    name: '10/2018108',
    outcome: () => windowClosed(2018108),
    errorClass: 'window_closed',
    action: null,
    code: 10,
    subcode: 2018108,
  },
  {
    name: 'window closed defaults to 10/2534022',
    outcome: () => windowClosed(),
    errorClass: 'window_closed',
    action: null,
    code: 10,
    subcode: 2534022,
  },
  {
    name: '10900 on a private-reply retry',
    outcome: () => alreadyReplied(),
    errorClass: 'already_done',
    action: null,
    code: 10900,
    subcode: null,
    method: 'sendPrivateReply',
    retryAfterAmbiguous: true,
  },
  {
    name: '551',
    outcome: () => code551(),
    errorClass: 'permanent',
    action: null,
    code: 551,
    subcode: null,
  },
  {
    name: '100/2534025',
    outcome: () => code2534025(),
    errorClass: 'permanent',
    action: null,
    code: 100,
    subcode: 2534025,
  },
  {
    name: '200/2534041',
    outcome: () => code2534041(),
    errorClass: 'permanent',
    action: null,
    code: 200,
    subcode: 2534041,
  },
  {
    name: '190',
    outcome: () => reauth190(),
    errorClass: 'permanent',
    action: 'reauth_required',
    code: 190,
    subcode: null,
  },
  {
    name: 'unknown code on a 4xx',
    outcome: () => unknown4xx(),
    errorClass: 'permanent',
    action: null,
    code: UNKNOWN_CODE,
    subcode: null,
  },
];

describe(`${ADR_0005_CONFIRMATION}: return each error class`, () => {
  it.each<ErrorRow>(ERROR_ROWS)(
    '$name',
    async ({
      outcome,
      errorClass,
      action,
      code,
      subcode,
      method = 'sendMessage',
      retryAfterAmbiguous = false,
    }) => {
      const { fake, signal } = setup();
      fake.script(method, outcome());

      const error = await rejectionOf(SENDS[method](fake, signal, retryAfterAmbiguous));

      expect(error).toBeInstanceOf(PlatformError);
      expect(error).toMatchObject({ errorClass, action, code, subcode });
    },
  );
});

describe(`${ADR_0005_WINDOW_GUARD}: expired`, () => {
  it("`expired` is the engine's 24h guard; no fake outcome produces it", async () => {
    const reachable: ReadonlySet<string> = new Set(ERROR_CLASSES.filter((c) => c !== 'expired'));
    const entries: Array<{
      row: string;
      method: WriteMethod;
      retryAfterAmbiguous: boolean;
      errorClass: string;
    }> = [];

    for (const { name, outcome } of ERROR_ROWS) {
      for (const method of WRITE_METHODS) {
        for (const retryAfterAmbiguous of [true, false]) {
          const { fake, signal } = setup();
          fake.script(method, outcome());
          const error = await rejectionOf(SENDS[method](fake, signal, retryAfterAmbiguous));
          const errorClass =
            error instanceof PlatformError ? error.errorClass : 'not a PlatformError';
          entries.push({ row: name, method, retryAfterAmbiguous, errorClass });
        }
      }
    }

    // A failure lists each offending row, method and flag, not just the class.
    expect(entries.filter((e) => !reachable.has(e.errorClass))).toEqual([]);
    expect(new Set(entries.map((e) => e.errorClass))).toEqual(reachable);
  });
});

describe(`${ADR_0005_ALREADY}: already replied`, () => {
  it('10900 on a private-reply retry is already_done', async () => {
    const { fake, signal } = setup();
    fake.script('sendPrivateReply', alreadyReplied(), alreadyReplied());

    await expect(privateReply(fake, signal, true)).rejects.toMatchObject({
      errorClass: 'already_done',
      code: 10900,
    });
    // Without a prior ambiguous attempt it is just an unknown code on a 400.
    await expect(privateReply(fake, signal, false)).rejects.toMatchObject({
      errorClass: 'permanent',
      code: 10900,
    });
  });

  it('551 with already-replied text is already_done only on a private-reply retry', async () => {
    const { fake, signal } = setup();
    const outcome = () => code551({ message: 'User already replied to this comment' });
    fake.script('sendPrivateReply', outcome(), outcome());
    fake.script('sendMessage', outcome());

    await expect(privateReply(fake, signal, true)).rejects.toMatchObject({
      errorClass: 'already_done',
    });
    await expect(privateReply(fake, signal, false)).rejects.toMatchObject({
      errorClass: 'permanent',
    });
    await expect(dm(fake, signal)).rejects.toMatchObject({ errorClass: 'permanent' });
  });

  it('the default already-replied pattern ignores case and also covers 100/2534025', async () => {
    const { fake, signal } = setup();
    fake.script('sendPrivateReply', code2534025({ message: 'ALREADY REPLIED to this comment' }));

    await expect(privateReply(fake, signal, true)).rejects.toMatchObject({
      errorClass: 'already_done',
      code: 100,
      subcode: 2534025,
    });
  });

  it('the already-replied pattern is configurable', async () => {
    const { fake, signal } = setup({ alreadyRepliedPattern: /replied before/i });
    fake.script(
      'sendPrivateReply',
      code2534025({ message: 'already replied' }),
      code2534025({ message: 'Replied before' }),
    );

    await expect(privateReply(fake, signal, true)).rejects.toMatchObject({
      errorClass: 'permanent',
    });
    await expect(privateReply(fake, signal, true)).rejects.toMatchObject({
      errorClass: 'already_done',
    });
  });
});

describe(`${ADR_0005_USAGE}: usage`, () => {
  it.each<[name: string, outcome: () => FakeOutcome, expected: UsageInfo]>([
    ['at 90 without a regain time', () => usageAt90(), { maxPercent: 90, regainAccessMs: null }],
    [
      'at 90 with a regain time',
      () => usageAt90(120_000),
      { maxPercent: 90, regainAccessMs: 120_000 },
    ],
    [
      'above 90 without a regain time',
      () => usageAbove90(),
      { maxPercent: 95, regainAccessMs: null },
    ],
    [
      'above 90 with a regain time',
      () => usageAbove90(60_000),
      { maxPercent: 95, regainAccessMs: 60_000 },
    ],
    ['below the threshold', () => usage(40), { maxPercent: 40, regainAccessMs: null }],
  ])('reports usage %s', async (_name, outcome, expected) => {
    const { fake, signal } = setup();
    fake.script('sendMessage', outcome());

    const result = await dm(fake, signal);

    expect(result.usage).toEqual(expected);
  });

  it('usage arrives on every send kind', async () => {
    const { fake, signal } = setup();
    for (const method of WRITE_METHODS) fake.script(method, usageAt90());
    const expected: UsageInfo = { maxPercent: 90, regainAccessMs: null };

    expect((await reply(fake, signal)).usage).toEqual(expected);
    expect((await privateReply(fake, signal)).usage).toEqual(expected);
    expect((await dm(fake, signal)).usage).toEqual(expected);
    expect((await dm(fake, signal)).usage).toBeNull();
  });

  it('a rate_limited failure carries the regain time', async () => {
    const { fake, signal } = setup();
    const carried: UsageInfo = { maxPercent: 100, regainAccessMs: 300_000 };
    fake.script('sendMessage', rateLimit(32, { usage: carried }));

    await expect(dm(fake, signal)).rejects.toMatchObject({
      errorClass: 'rate_limited',
      action: 'pause_account',
      usage: { maxPercent: 100, regainAccessMs: 300_000 },
    });
  });
});

describe(`${ADR_0005_CONFIRMATION}; ${ADR_0005_ECHO_WINDOW}: emit or withhold echoes`, () => {
  it('a sent DM emits its echo with the send time, before the call resolves', async () => {
    const { fake, echoes, signal } = setup();
    let resolved = false;
    let seenBeforeResolve = false;
    fake.onEcho(() => {
      seenBeforeResolve = !resolved;
    });

    const p = dm(fake, signal);
    void p.then(
      () => {
        resolved = true;
      },
      () => {},
    );
    const result = await p;

    expect(seenBeforeResolve).toBe(true);
    expect(echoes).toEqual([echoOf(result.messageId, START)]);
  });

  it('a private reply emits an echo to the comment author', async () => {
    const { fake, echoes, signal } = setup();

    const result = await privateReply(fake, signal);

    expect(echoes).toEqual([echoOf(result.messageId, START)]);
  });

  it('a private reply can delay its echo until flushEchoes', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendPrivateReply', success({ echo: { delayMs: 60_000 } }));

    await expect(privateReply(fake, signal)).resolves.toEqual({
      messageId: 'fake-mid-1',
      recipientId: LEAD,
      usage: null,
    });
    expect(echoes).toEqual([]);

    expect(fake.flushEchoes()).toBe(1);
    expect(echoes).toEqual([echoOf('fake-mid-1', START)]);
  });

  it('a delayed echo waits for flushEchoes and keeps the send time', async () => {
    const { clock, fake, echoes, signal } = setup();
    fake.script('sendMessage', success({ echo: { delayMs: 60_000 } }));

    await dm(fake, signal);
    expect(echoes).toEqual([]);

    clock.advance(60_000);
    expect(fake.flushEchoes()).toBe(1);
    expect(fake.flushEchoes()).toBe(0);
    expect(echoes).toEqual([echoOf('fake-mid-1', START)]);
  });

  it('flushEchoes emits every pending echo in send order, whatever the delays', async () => {
    const { clock, fake, echoes, signal } = setup();
    fake.script(
      'sendMessage',
      success({ echo: { delayMs: 60_000 } }),
      success({ echo: { delayMs: 1_000 } }),
    );

    await dm(fake, signal);
    clock.advance(1_000);
    await dm(fake, signal);

    expect(fake.flushEchoes()).toBe(2);
    expect(echoes.map((e) => e.mid)).toEqual(['fake-mid-1', 'fake-mid-2']);
    expect(echoes.map((e) => e.sentAt.getTime())).toEqual([
      START.getTime(),
      START.getTime() + 1_000,
    ]);
  });

  it('every echo listener receives the echo, including one added after the send', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendMessage', success({ echo: { delayMs: 1_000 } }));

    await dm(fake, signal);
    const late: FakeEcho[] = [];
    fake.onEcho((e) => {
      late.push(e);
    });
    fake.flushEchoes();

    expect(echoes).toEqual([echoOf('fake-mid-1', START)]);
    expect(late).toEqual([echoOf('fake-mid-1', START)]);
  });

  it('echo listeners are called in registration order', async () => {
    const { fake, signal } = setup();
    const order: string[] = [];
    fake.onEcho(() => {
      order.push('first');
    });
    fake.onEcho(() => {
      order.push('second');
    });

    await dm(fake, signal);

    expect(order).toEqual(['first', 'second']);
  });

  it('an echo queued by a listener during a flush waits for the next flush', async () => {
    const { fake, echoes, signal } = setup();
    fake.script(
      'sendMessage',
      success({ echo: { delayMs: 1_000 } }),
      success({ echo: { delayMs: 1_000 } }),
    );
    await dm(fake, signal);
    const sentByListener: Promise<unknown>[] = [];
    fake.onEcho(() => {
      if (sentByListener.length === 0) sentByListener.push(dm(fake, signal));
    });

    expect(fake.flushEchoes()).toBe(1);
    expect(echoes.map((e) => e.mid)).toEqual(['fake-mid-1']);

    await Promise.all(sentByListener);
    expect(fake.flushEchoes()).toBe(1);
    expect(echoes.map((e) => e.mid)).toEqual(['fake-mid-1', 'fake-mid-2']);
  });

  it('an echo listener failure surfaces from the send', async () => {
    const { fake, signal } = setup();
    fake.onEcho(() => {
      throw new Error('router down');
    });

    await expect(dm(fake, signal)).rejects.toThrow('router down');
  });

  it('a listener failure during flushEchoes keeps the remaining echoes pending', async () => {
    const { fake, echoes, signal } = setup();
    fake.script(
      'sendMessage',
      success({ echo: { delayMs: 1_000 } }),
      success({ echo: { delayMs: 1_000 } }),
    );
    await dm(fake, signal);
    await dm(fake, signal);
    let failed = false;
    fake.onEcho(() => {
      if (!failed) {
        failed = true;
        throw new Error('router down');
      }
    });

    expect(() => fake.flushEchoes()).toThrow('router down');
    expect(echoes.map((e) => e.mid)).toEqual(['fake-mid-1']);

    expect(fake.flushEchoes()).toBe(1);
    expect(echoes.map((e) => e.mid)).toEqual(['fake-mid-1', 'fake-mid-2']);
  });

  it('without a clock, a delayed echo is released by flushEchoes', async () => {
    const fake = createFakePlatform();
    const collected: FakeEcho[] = [];
    fake.onEcho((e) => {
      collected.push(e);
    });
    fake.script('sendMessage', success({ echo: { delayMs: 60_000 } }));

    await dm(fake, new AbortController().signal);

    expect(fake.flushEchoes()).toBe(1);
    expect(collected).toEqual([echoOf('fake-mid-1', new Date(SYNTHETIC_START_MS))]);
  });
});

describe(`${ADR_0005_NO_ECHO}: withheld echo`, () => {
  it('a withheld echo never arrives', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendMessage', success({ echo: 'withhold' }));

    await expect(dm(fake, signal)).resolves.toMatchObject({ messageId: 'fake-mid-1' });
    expect(fake.flushEchoes()).toBe(0);
    expect(echoes).toEqual([]);
  });
});

describe(`${ADR_0005_REPLY_PAGES}: paged replies`, () => {
  it('a reply read returns every page', async () => {
    const { fake, signal } = setup({ pageSize: 2 });
    const expected = seedReplies(fake, 5);
    fake.comments.add({
      id: 'reply-elsewhere',
      authorId: 'u9',
      text: 'other',
      parentId: OTHER_COMMENT,
    });

    await expect(readReplies(fake, signal)).resolves.toEqual(expected);
    expect(fake.calls.at(-1)?.pages).toBe(3);
  });

  it.each<[name: string, replies: number, pageSize: number | null, pages: number]>([
    ['no replies is one page', 0, null, 1],
    ['an exact multiple of the page size', 4, 2, 2],
    ['one reply on the default page size', 1, null, 1],
    ['a full default page of 25', 25, null, 1],
    ['one past the default page of 25', 26, null, 2],
  ])('page counts at the edges: %s', async (_name, replies, pageSize, pages) => {
    const { fake, signal } = setup(pageSize === null ? {} : { pageSize });
    seedReplies(fake, replies);

    await expect(readReplies(fake, signal)).resolves.toHaveLength(replies);
    expect(fake.calls.at(-1)?.pages).toBe(pages);
  });
});

describe(`${ADR_0005_TOP_LEVEL}: reply to a reply`, () => {
  it('a reply to a reply attaches to the top-level comment', async () => {
    const { fake, signal } = setup();
    fake.comments.add({
      id: REPLY_COMMENT,
      authorId: OTHER_LEAD,
      text: 'me too',
      parentId: COMMENT,
    });

    await reply(fake, signal, REPLY_COMMENT);

    await expect(readReplies(fake, signal)).resolves.toContainEqual(
      expect.objectContaining({ id: 'fake-comment-1', fromId: ACCOUNT, parentId: COMMENT }),
    );
    await expect(readReplies(fake, signal, REPLY_COMMENT)).resolves.toEqual([]);
  });

  it('a seeded comment defaults to top level, stamped with the clock reading', () => {
    const { clock, fake } = setup();
    clock.advance(5_000);
    const seed = { id: OTHER_COMMENT, authorId: OTHER_LEAD, text: COMMENT_TEXT };
    const expected = { ...seed, parentId: null, timestamp: at(5_000) };

    expect(fake.comments.add(seed)).toEqual(expected);
    expect(fake.comments.get(OTHER_COMMENT)).toEqual(expected);
  });
});

describe(`${ADR_0005_READ_ERROR}: read error`, () => {
  it('a read error fails the read and the next read succeeds', async () => {
    const { fake, signal } = setup();
    const expected = seedReplies(fake, 1);
    fake.script('listCommentReplies', readError());

    await expect(readReplies(fake, signal)).rejects.toMatchObject({
      errorClass: 'retryable',
      httpStatus: 500,
      phase: 'after_write',
    });
    expect(fake.calls.at(-1)?.pages).toBeNull();

    await expect(readReplies(fake, signal)).resolves.toEqual(expected);
    expect(fake.calls.at(-1)?.pages).toBe(1);
  });
});

describe(`${ADR_0004_SUBSCRIPTION}: subscription`, () => {
  it('subscribe records fields per account and getSubscribedApps reports them', async () => {
    const { fake, signal } = setup();

    await expect(subscribedApps(fake, signal)).resolves.toEqual({ fields: [] });
    await subscribe(fake, signal, ['comments', 'messages']);
    await expect(subscribedApps(fake, signal)).resolves.toEqual({
      fields: ['comments', 'messages'],
    });
    await expect(subscribedApps(fake, signal, OTHER_ACCOUNT)).resolves.toEqual({ fields: [] });
  });

  it('getSubscribedApps can report missing fields', async () => {
    const { fake, signal } = setup();
    await subscribe(fake, signal, ['comments', 'messages']);
    fake.script('getSubscribedApps', success({ fields: ['comments'] }));

    await expect(subscribedApps(fake, signal)).resolves.toEqual({ fields: ['comments'] });
  });

  it('subscription calls can fail', async () => {
    const { fake, signal } = setup();
    fake.script('getSubscribedApps', readError());
    fake.script('subscribe', reauth190());

    await expect(subscribedApps(fake, signal)).rejects.toMatchObject({
      errorClass: 'retryable',
      httpStatus: 500,
    });
    await expect(subscribe(fake, signal, ['comments'])).rejects.toMatchObject({
      errorClass: 'permanent',
      action: 'reauth_required',
      code: 190,
    });
  });

  it('a read error on subscribe records no fields', async () => {
    const { fake, signal } = setup();
    fake.script('subscribe', readError());

    await expect(subscribe(fake, signal, ['comments'])).rejects.toMatchObject({
      errorClass: 'retryable',
      httpStatus: 500,
    });
    await expect(subscribedApps(fake, signal)).resolves.toEqual({ fields: [] });
  });
});

describe(`${ADR_0005_STALL}: blocked calls`, () => {
  it.each<[method: FakeMethod, errorClass: ErrorClass, phase: ErrorPhase]>([
    ['replyToComment', 'ambiguous', 'after_write'],
    ['sendPrivateReply', 'ambiguous', 'after_write'],
    ['sendMessage', 'ambiguous', 'after_write'],
    ['listCommentReplies', 'retryable', 'before_write'],
    ['getSubscribedApps', 'retryable', 'before_write'],
    ['subscribe', 'retryable', 'before_write'],
  ])(
    'a blocked %s settles only when its signal aborts, as %s/%s, with no side effects',
    async (method, errorClass, phase) => {
      const { fake, echoes, signal } = setup();
      fake.blockForever(method);
      const ac = new AbortController();

      const p = CALLS[method](fake, ac.signal);
      await expectPending(p);
      expect(fake.calls.map((c) => c.method)).toEqual([method]);

      ac.abort();
      const error = await rejectionOf(p);
      expect(error).toBeInstanceOf(PlatformError);
      expect(error).toMatchObject({ errorClass, phase });
      expect(echoes).toEqual([]);
      expect(fake.comments.repliesOf(COMMENT)).toEqual([]);
      await expect(subscribedApps(fake, signal)).resolves.toEqual({ fields: [] });
    },
  );

  it('blockForever is one-shot and queued after scripted outcomes', async () => {
    const { fake } = setup();
    fake.script('sendMessage', code2());
    fake.blockForever('sendMessage');
    const blocked = new AbortController();

    await expect(dm(fake, new AbortController().signal)).rejects.toMatchObject({
      errorClass: 'ambiguous',
      code: 2,
    });

    const p = dm(fake, blocked.signal);
    await expectPending(p);
    blocked.abort();
    await expect(p).rejects.toMatchObject({ errorClass: 'ambiguous', phase: 'after_write' });

    await expect(dm(fake, new AbortController().signal)).resolves.toMatchObject({
      messageId: 'fake-mid-1',
    });
  });

  it('an already-aborted signal fails before the write and leaves the script queued', async () => {
    const { fake, echoes, signal } = setup();
    fake.script('sendMessage', code2());

    await expect(dm(fake, AbortSignal.abort())).rejects.toMatchObject({
      errorClass: 'retryable',
      phase: 'before_write',
    });
    expect(fake.calls.map((c) => c.method)).toEqual(['sendMessage']);
    expect(echoes).toEqual([]);

    await expect(dm(fake, signal)).rejects.toMatchObject({ errorClass: 'ambiguous', code: 2 });
  });
});

describe(`${ADR_0005_CONFIRMATION}: script() rejects outcomes the real call could not produce`, () => {
  it.each<[name: string, act: (fake: FakePlatform) => void, message: RegExp]>([
    [
      'no outcomes',
      (fake) => {
        fake.script('sendMessage');
      },
      /FakePlatform\.script: sendMessage needs at least one outcome/,
    ],
    [
      'unknown method',
      (fake) => {
        fake.script('nope' as FakeMethod, success());
      },
      /FakePlatform\.script: unknown method "nope"/,
    ],
    [
      'read error on a send',
      (fake) => {
        fake.script('sendMessage', readError());
      },
      /read_error is not valid for sendMessage/,
    ],
    [
      'landed timeout on a read',
      (fake) => {
        fake.script('listCommentReplies', timeoutAfterSend({ landed: true }));
      },
      /after_write_network\.landed is not valid for listCommentReplies/,
    ],
    [
      'landed Meta error on a subscription read',
      (fake) => {
        fake.script('getSubscribedApps', code2({ landed: true }));
      },
      /meta_error\.landed is not valid for getSubscribedApps/,
    ],
    [
      'echo on a comment reply',
      (fake) => {
        fake.script('replyToComment', success({ echo: 'withhold' }));
      },
      /success\.echo is not valid for replyToComment/,
    ],
    [
      'recipientId on a DM',
      (fake) => {
        fake.script('sendMessage', success({ recipientId: 'x' }));
      },
      /success\.recipientId is not valid for sendMessage/,
    ],
    [
      'fields on subscribe',
      (fake) => {
        fake.script('subscribe', success({ fields: [] }));
      },
      /success\.fields is not valid for subscribe/,
    ],
    [
      'usage on a subscription read',
      (fake) => {
        fake.script('getSubscribedApps', usageAt90());
      },
      /success\.usage is not valid for getSubscribedApps/,
    ],
    [
      'echo on a landed comment reply timeout',
      (fake) => {
        fake.script('replyToComment', timeoutAfterSend({ landed: true, echo: 'withhold' }));
      },
      /after_write_network\.echo is not valid for replyToComment/,
    ],
    [
      'echo on a Meta error that did not land',
      (fake) => {
        fake.script('sendMessage', code2({ echo: 'withhold' }));
      },
      /meta_error\.echo needs landed: true/,
    ],
    [
      'echo on a reset that did not land',
      (fake) => {
        fake.script(
          'sendPrivateReply',
          resetAfterSend({ landed: false, echo: { delayMs: 1_000 } }),
        );
      },
      /after_write_network\.echo needs landed: true/,
    ],
    [
      'blockForever on an unknown method',
      (fake) => {
        fake.blockForever('nope' as FakeMethod);
      },
      /FakePlatform\.blockForever: unknown method "nope"/,
    ],
  ])('%s', (_name, act, message) => {
    const { fake } = setup();

    const error = thrownBy(() => {
      act(fake);
    });

    expect(error).toBeInstanceOf(TypeError);
    expect(error).toHaveProperty('message', expect.stringMatching(message));
  });

  it('a rejected script() leaves the queue unchanged', async () => {
    const { fake, signal } = setup();

    expect(() => {
      fake.script('sendMessage', code2(), readError());
    }).toThrow(TypeError);

    await expect(dm(fake, signal)).resolves.toMatchObject({ messageId: 'fake-mid-1' });
  });

  it.each<[name: string, act: () => unknown, ctor: new () => Error, fragment: string]>([
    ['fractional code', () => code(1.5), RangeError, '1.5'],
    ['negative code', () => code(-1), RangeError, '-1'],
    ['fractional subcode', () => code(1, 2.5), RangeError, '2.5'],
    ['non-error http status', () => code(1, null, { httpStatus: 302 }), RangeError, '302'],
    ['NaN usage percent', () => usage(Number.NaN), RangeError, 'NaN'],
    ['negative regain time', () => usage(90, -1), RangeError, '-1'],
    ['negative echo delay', () => success({ echo: { delayMs: -1 } }), RangeError, '-1'],
    [
      'negative echo delay on a landed timeout',
      () => timeoutAfterSend({ landed: true, echo: { delayMs: -1 } }),
      RangeError,
      '-1',
    ],
    [
      'infinite echo delay on a landed Meta error',
      () => code(2, null, { landed: true, echo: { delayMs: Number.POSITIVE_INFINITY } }),
      RangeError,
      'Infinity',
    ],
    ['empty recipientId', () => success({ recipientId: '' }), RangeError, 'recipientId'],
    ['zero page size', () => createFakePlatform({ pageSize: 0 }), RangeError, '0'],
    ['fractional page size', () => createFakePlatform({ pageSize: 1.5 }), RangeError, '1.5'],
    [
      'non-RegExp already-replied pattern',
      () => createFakePlatform({ alreadyRepliedPattern: 'already' as unknown as RegExp }),
      TypeError,
      'alreadyRepliedPattern',
    ],
  ])(
    'builders and options reject values no Meta response carries: %s',
    (_name, act, ctor, fragment) => {
      const error = thrownBy(act);

      expect(error).toBeInstanceOf(ctor);
      expect(error).toHaveProperty('message', expect.stringContaining(fragment));
    },
  );

  it('the comment store rejects a duplicate id', () => {
    const { fake } = setup();

    expect(() => fake.comments.add({ id: COMMENT, authorId: 'u9', text: 'again' })).toThrow(
      /comment-top-1/,
    );
  });

  it('the comment store rejects an empty id', () => {
    const { fake } = setup();

    const error = thrownBy(() => fake.comments.add({ id: '', authorId: LEAD, text: COMMENT_TEXT }));

    expect(error).toBeInstanceOf(Error);
    expect(error).toHaveProperty('message', expect.stringContaining('non-empty id'));
  });
});

describe(`${ADR_0005_CONFIRMATION}: reset()`, () => {
  it('reset clears calls, scripts, comments, subscriptions, pending echoes and ids, and keeps listeners', async () => {
    const { fake, echoes, signal } = setup();
    const calls = fake.calls;
    fake.script('sendMessage', success({ echo: { delayMs: 60_000 } }), code2());
    await dm(fake, signal);
    await privateReply(fake, signal, false, UNSEEDED_COMMENT);
    await subscribe(fake, signal, ['comments']);

    fake.reset();

    expect(fake.calls).toBe(calls);
    expect(calls).toHaveLength(0);
    expect(fake.flushEchoes()).toBe(0);
    expect(fake.comments.get(COMMENT)).toBeUndefined();
    await expect(subscribedApps(fake, signal)).resolves.toEqual({ fields: [] });

    // code2 was cleared and the id counters restarted; the pre-reset listener still hears echoes.
    await expect(dm(fake, signal)).resolves.toMatchObject({ messageId: 'fake-mid-1' });
    expect(echoes).toHaveLength(2);
    expect(echoes.at(-1)?.mid).toBe('fake-mid-1');

    // A fresh comment first proves the generated-recipient memo was cleared, not just the counter.
    await expect(privateReply(fake, signal, false, UNSEEDED_COMMENT_2)).resolves.toMatchObject({
      recipientId: 'fake-igsid-1',
    });
    await expect(privateReply(fake, signal, false, UNSEEDED_COMMENT)).resolves.toMatchObject({
      recipientId: 'fake-igsid-2',
    });
  });

  it('reset restarts the call sequence at 1', async () => {
    const { fake, signal } = setup();
    await dm(fake, signal);
    await dm(fake, signal);

    fake.reset();
    await dm(fake, signal);

    expect(fake.calls.map((c) => c.seq)).toEqual([1]);
  });

  it('reset clears a queued blockForever', async () => {
    const { fake } = setup();
    fake.blockForever('sendMessage');
    fake.reset();
    const ac = new AbortController();

    const p = dm(fake, ac.signal);
    await tick();
    await tick();
    // Releases a call that wrongly blocked, so the assertion fails instead of hanging.
    ac.abort();

    await expect(p).resolves.toMatchObject({ messageId: 'fake-mid-1' });
  });

  it('a call blocked before reset stays pending until its own signal aborts', async () => {
    const { fake } = setup();
    fake.blockForever('sendMessage');
    const ac = new AbortController();
    const p = dm(fake, ac.signal);
    await expectPending(p);

    fake.reset();

    await expectPending(p);
    ac.abort();
    await expect(p).rejects.toMatchObject({ errorClass: 'ambiguous', phase: 'after_write' });
  });
});

describe('generated identifier prefixes', () => {
  it('prefixes message, comment, and generated recipient identifiers', async () => {
    const { fake, signal } = setup({ idPrefix: 'worker-' });
    expect((await dm(fake, signal)).messageId).toBe('worker-fake-mid-1');
    expect((await reply(fake, signal)).commentId).toBe('worker-fake-comment-1');
    const result = await privateReply(fake, signal, false, UNSEEDED_COMMENT);
    expect(result.messageId).toBe('worker-fake-mid-2');
    expect(result.recipientId).toBe('worker-fake-igsid-1');
  });
});
