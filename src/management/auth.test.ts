import { createHmac } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { ZodError } from 'zod';
import { signToken, verifyToken } from './auth.ts';
import { decodeCursor, encodeCursor, parsePage } from './cursor.ts';
import { HttpError } from './http-errors.ts';

const ADR_0007_ROW_14_TOKEN =
  'ADR-0007 row 14: "accepts only requests carrying a gateway-issued token (HMAC-signed with a shared secret from config, short expiry) that names the account id" ... "Missing or invalid token → 401"';
const ADR_0007_ROW_14_ROTATION =
  'ADR-0007 row 14: "Rotation: config accepts a current and a previous secret, so the gateway can switch keys without downtime"';
const ADR_0005_APP_ROW = 'ADR-0005: "one extra row with `account_id = \'*\'` for app-wide pauses"';
const ADR_0008_ROW_13_PAGES =
  'ADR-0008 row 13: "Pages are keyset on `(created_at, id)` descending" ... "default 50, maximum 200, with an opaque `nextCursor`"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const FIVE_MIN_MS = 5 * 60_000;
const EXPIRES_AT = new Date(T0.getTime() + FIVE_MIN_MS);
const EXP_SECONDS = EXPIRES_AT.getTime() / 1000;
const ACCT_A = 'acct-a';
const SECRET = 'current-secret-0123456789abcdef';
const PREVIOUS_SECRET = 'previous-secret-0123456789abcdef';
const OTHER_SECRET = 'other-secret-0123456789abcdef';
const ROW_ID = '0b9a7d0e-6c43-4f4e-9a52-6e1f0f6a2b11';

function b64url(text: string): string {
  return Buffer.from(text, 'utf8').toString('base64url');
}

// Builds a token the way the external gateway does, independently of signToken.
function gatewayToken(payload: unknown, secret: string): string {
  const first = b64url(JSON.stringify(payload));
  const sig = createHmac('sha256', secret).update(first).digest('base64url');
  return `${first}.${sig}`;
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

function thrownBy(fn: () => unknown): unknown {
  try {
    fn();
  } catch (err) {
    return err;
  }
  throw new Error('expected the call to throw');
}

describe(`${ADR_0007_ROW_14_TOKEN}: signToken and verifyToken`, () => {
  it('a signed token verifies to its account id before expiry', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, SECRET);

    expect(verifyToken(token, [SECRET], T0)).toEqual({ accountId: ACCT_A });
  });

  it('signToken builds the same "HMAC-signed with a shared secret from config" token the gateway issues', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, SECRET);

    expect(token).toBe(gatewayToken({ acc: ACCT_A, exp: EXP_SECONDS }, SECRET));
  });

  it('a gateway-made token verifies', () => {
    const token = gatewayToken({ acc: ACCT_A, exp: EXP_SECONDS }, SECRET);

    expect(verifyToken(token, [SECRET], T0)).toEqual({ accountId: ACCT_A });
  });

  it('a tampered payload is rejected', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, SECRET);
    const [, sig] = token.split('.');
    const forged = `${b64url(JSON.stringify({ acc: 'acct-b', exp: EXP_SECONDS }))}.${required(sig, 'a signature part')}`;

    expect(verifyToken(forged, [SECRET], T0)).toBeNull();
  });

  it('a token signed with a secret not in config is rejected', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, OTHER_SECRET);

    expect(verifyToken(token, [SECRET, PREVIOUS_SECRET], T0)).toBeNull();
  });

  it('"short expiry": from its expiry instant on, a token is a "Missing or invalid token"', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, SECRET);

    expect(verifyToken(token, [SECRET], new Date(EXPIRES_AT.getTime() - 1))).toEqual({
      accountId: ACCT_A,
    });
    expect(verifyToken(token, [SECRET], EXPIRES_AT)).toBeNull();
    expect(verifyToken(token, [SECRET], new Date(EXPIRES_AT.getTime() + 1))).toBeNull();
  });

  it('with no secret in config every token is rejected', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, SECRET);

    expect(verifyToken(token, [], T0)).toBeNull();
  });

  it('a signature of the wrong length is rejected without throwing', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, SECRET);

    expect(verifyToken(token.slice(0, -4), [SECRET], T0)).toBeNull();
    expect(verifyToken(`${token}AAAA`, [SECRET], T0)).toBeNull();
  });

  it.each([
    ['an empty string', ''],
    ['no separator', 'abc'],
    ['three parts', 'a.b.c'],
    ['an empty signature', `${b64url(JSON.stringify({ acc: ACCT_A, exp: EXP_SECONDS }))}.`],
  ])('a malformed token (%s) is rejected', (_label, token) => {
    expect(verifyToken(token, [SECRET], T0)).toBeNull();
  });

  it.each([
    ['a payload that is not JSON', 'not json'],
    ['a payload without acc', JSON.stringify({ exp: EXP_SECONDS })],
    ['an empty acc', JSON.stringify({ acc: '', exp: EXP_SECONDS })],
    ['a non-numeric exp', JSON.stringify({ acc: ACCT_A, exp: 'soon' })],
    ['a JSON null payload', 'null'],
  ])('a correctly signed token with %s is rejected', (_label, payloadText) => {
    const first = b64url(payloadText);
    const sig = createHmac('sha256', SECRET).update(first).digest('base64url');

    expect(verifyToken(`${first}.${sig}`, [SECRET], T0)).toBeNull();
  });
});

describe(`${ADR_0007_ROW_14_ROTATION}`, () => {
  it('a token signed with the previous secret verifies', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, PREVIOUS_SECRET);

    expect(verifyToken(token, [SECRET, PREVIOUS_SECRET], T0)).toEqual({ accountId: ACCT_A });
  });

  it('a token signed with the current secret verifies while a previous one is configured', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, SECRET);

    expect(verifyToken(token, [SECRET, PREVIOUS_SECRET], T0)).toEqual({ accountId: ACCT_A });
  });

  it('once the previous secret is dropped from config its tokens are rejected', () => {
    const token = signToken({ accountId: ACCT_A, expiresAt: EXPIRES_AT }, PREVIOUS_SECRET);

    expect(verifyToken(token, [SECRET], T0)).toBeNull();
  });
});

describe(`${ADR_0005_APP_ROW}`, () => {
  it("a correctly signed, unexpired token naming the app-wide '*' row is rejected", () => {
    const signed = signToken({ accountId: '*', expiresAt: EXPIRES_AT }, SECRET);
    const fromGateway = gatewayToken({ acc: '*', exp: EXP_SECONDS }, SECRET);

    expect(verifyToken(signed, [SECRET], T0)).toBeNull();
    expect(verifyToken(fromGateway, [SECRET], T0)).toBeNull();
  });

  it('an account id that only contains * still verifies', () => {
    const token = gatewayToken({ acc: 'acct-*', exp: EXP_SECONDS }, SECRET);

    expect(verifyToken(token, [SECRET], T0)).toEqual({ accountId: 'acct-*' });
  });
});

describe(`${ADR_0008_ROW_13_PAGES}: encodeCursor and decodeCursor`, () => {
  it('a cursor decodes to the (created_at, id) it was encoded from', () => {
    const t = new Date('2026-01-01T00:00:00.123Z');

    expect(decodeCursor(encodeCursor({ t, id: ROW_ID }))).toEqual({ t, id: ROW_ID });
  });

  it('a cursor is URL-safe, so it can travel in a query string as is', () => {
    const cursor = encodeCursor({ t: T0, id: ROW_ID });

    expect(encodeURIComponent(cursor)).toBe(cursor);
  });

  it.each([
    ['an empty string', ''],
    ['non-base64url text', 'not a cursor!!'],
    ['base64url of non-JSON', b64url('hello')],
    ['base64url of JSON null', b64url('null')],
    ['a missing id', b64url(JSON.stringify({ t: T0.toISOString() }))],
    ['an invalid time', b64url(JSON.stringify({ t: 'yesterday', id: ROW_ID }))],
  ])('a garbage cursor (%s) throws HttpError 400', (_label, cursor) => {
    const err = thrownBy(() => decodeCursor(cursor));

    expect(err).toBeInstanceOf(HttpError);
    expect(err).toMatchObject({ status: 400 });
  });
});

describe(`${ADR_0008_ROW_13_PAGES}: parsePage`, () => {
  it('an empty query gives the default limit of 50 and no cursor', () => {
    const page = parsePage({});

    expect(page.limit).toBe(50);
    expect(page.after).toBeUndefined();
  });

  it('a query-string limit up to the maximum of 200 is kept', () => {
    expect(parsePage({ limit: '200' }).limit).toBe(200);
    expect(parsePage({ limit: '1' }).limit).toBe(1);
  });

  it.each([['201'], ['0'], ['-1'], ['1.5'], ['abc']])(
    'limit %s is rejected with a ZodError',
    (limit) => {
      expect(() => parsePage({ limit })).toThrow(ZodError);
    },
  );

  it('a cursor becomes the keyset position after which the page starts', () => {
    const t = new Date('2026-01-01T00:05:00.000Z');

    expect(parsePage({ cursor: encodeCursor({ t, id: ROW_ID }), limit: '10' })).toEqual({
      limit: 10,
      after: { t, id: ROW_ID },
    });
  });

  it('a garbage cursor throws HttpError 400', () => {
    const err = thrownBy(() => parsePage({ cursor: 'garbage' }));

    expect(err).toBeInstanceOf(HttpError);
    expect(err).toMatchObject({ status: 400 });
  });
});

describe('HttpError', () => {
  it('carries its status, code, message and details', () => {
    const err = new HttpError(409, 'conflict', 'already there', { field: 'name' });

    expect(err).toBeInstanceOf(Error);
    expect(err).toMatchObject({
      status: 409,
      code: 'conflict',
      message: 'already there',
      details: { field: 'name' },
    });
  });
});
