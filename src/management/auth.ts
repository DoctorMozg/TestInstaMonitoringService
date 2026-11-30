import { createHmac, timingSafeEqual } from 'node:crypto';
import { z } from 'zod';

// ADR-0007 row 14 gateway token: base64url(JSON {acc, exp}) + '.' + base64url(HMAC-SHA256(secret, first part)).

// ADR-0005's app-wide accounts row; no gateway token may act as it.
const APP_WIDE_ACCOUNT = '*';

const claimsSchema = z.object({
  acc: z
    .string()
    .min(1)
    .refine((acc) => acc !== APP_WIDE_ACCOUNT),
  exp: z.number(),
});

function assertSecret(fn: string, secret: string): void {
  if (secret === '') throw new RangeError(`${fn}: a secret must be non-empty`);
}

function sign(firstPart: string, secret: string): string {
  return createHmac('sha256', secret).update(firstPart).digest('base64url');
}

// Comparing the canonical base64url text, not decoded bytes, because Node's decoder skips stray characters.
function signatureMatches(firstPart: string, signature: string, secret: string): boolean {
  const expected = Buffer.from(sign(firstPart, secret), 'utf8');
  const given = Buffer.from(signature, 'utf8');
  return expected.length === given.length && timingSafeEqual(expected, given);
}

function parseClaims(firstPart: string): z.infer<typeof claimsSchema> | null {
  let json: unknown;
  try {
    json = JSON.parse(Buffer.from(firstPart, 'base64url').toString('utf8'));
  } catch (err) {
    if (err instanceof SyntaxError) return null;
    throw err;
  }
  const parsed = claimsSchema.safeParse(json);
  return parsed.success ? parsed.data : null;
}

export function signToken(claims: { accountId: string; expiresAt: Date }, secret: string): string {
  assertSecret('signToken', secret);
  if (claims.accountId === '') throw new RangeError('signToken: accountId must be non-empty');
  const expMs = claims.expiresAt.getTime();
  if (Number.isNaN(expMs)) {
    throw new RangeError(`signToken: expiresAt must be a valid Date: ${String(claims.expiresAt)}`);
  }
  // exp is epoch seconds; flooring can only make the token expire earlier.
  const payload = JSON.stringify({ acc: claims.accountId, exp: Math.floor(expMs / 1000) });
  const firstPart = Buffer.from(payload, 'utf8').toString('base64url');
  return `${firstPart}.${sign(firstPart, secret)}`;
}

export function verifyToken(
  token: string,
  secrets: readonly string[],
  now: Date,
): { accountId: string } | null {
  if (Number.isNaN(now.getTime())) {
    throw new RangeError(`verifyToken: now must be a valid Date: ${String(now)}`);
  }
  for (const secret of secrets) assertSecret('verifyToken', secret);
  const parts = token.split('.');
  if (parts.length !== 2) return null;
  const [firstPart = '', signature = ''] = parts;
  if (firstPart === '' || signature === '') return null;
  if (!secrets.some((secret) => signatureMatches(firstPart, signature, secret))) return null;
  const claims = parseClaims(firstPart);
  if (claims === null || claims.exp * 1000 <= now.getTime()) return null;
  return { accountId: claims.acc };
}
