import { createHmac } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { verifySignature } from './signature.ts';

const ADR_0007_ROW_8 =
  'ADR-0007 row 8: "HMAC-SHA256 of the raw body with the app secret, compared with `crypto.timingSafeEqual`. A bad or missing signature returns 401"';

const SECRET = 'test-app-secret';
const BODY = Buffer.from('{"object":"instagram","entry":[]}');

function sign(body: Buffer, secret: string): string {
  return `sha256=${createHmac('sha256', secret).update(body).digest('hex')}`;
}

describe(`${ADR_0007_ROW_8}`, () => {
  it('accepts a valid sha256=<hex> header', () => {
    expect(verifySignature(BODY, sign(BODY, SECRET), SECRET)).toBe(true);
  });

  it('rejects a digest made with another secret', () => {
    expect(verifySignature(BODY, sign(BODY, 'other-secret'), SECRET)).toBe(false);
  });

  it('rejects a valid digest of a different body', () => {
    const tampered = Buffer.from('{"object":"instagram","entry":[{}]}');
    expect(verifySignature(tampered, sign(BODY, SECRET), SECRET)).toBe(false);
  });

  it('rejects a missing header', () => {
    expect(verifySignature(BODY, undefined, SECRET)).toBe(false);
  });

  const valid = sign(BODY, SECRET);
  it.each([
    ['empty', ''],
    ['prefix only', 'sha256='],
    ['short digest', 'sha256=abcd'],
    ['long digest', `${valid}00`],
    ['non-hex digest of the right length', `sha256=${'zz'.repeat(32)}`],
    ['no prefix', valid.slice('sha256='.length)],
    ['wrong algorithm prefix', valid.replace('sha256=', 'sha1=')],
  ])('returns false without throwing for a malformed header (%s)', (_label, header) => {
    expect(verifySignature(BODY, header, SECRET)).toBe(false);
  });
});
