import { createHmac, timingSafeEqual } from 'node:crypto';

const HEADER = /^sha256=([0-9a-f]+)$/i;

export function verifySignature(
  rawBody: Buffer,
  header: string | undefined,
  appSecret: string,
): boolean {
  // An empty key makes the HMAC forgeable by anyone, so it is a configuration error, not a bad request.
  if (appSecret === '') throw new TypeError('verifySignature: appSecret is empty');
  const hex = header === undefined ? undefined : HEADER.exec(header)?.[1];
  if (hex === undefined || hex.length % 2 !== 0) return false;
  const given = Buffer.from(hex, 'hex');
  const expected = createHmac('sha256', appSecret).update(rawBody).digest();
  // timingSafeEqual throws on a length mismatch, so the length check comes first.
  return given.length === expected.length && timingSafeEqual(given, expected);
}
