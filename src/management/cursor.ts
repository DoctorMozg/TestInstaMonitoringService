import { z } from 'zod';
import { HttpError } from './http-errors.ts';

// ADR-0008 row 13 keyset pages on (created_at, id) descending: default 50, maximum 200.
const DEFAULT_LIMIT = 50;
const MAX_LIMIT = 200;
const BASE64URL = /^[A-Za-z0-9_-]+$/;

const positionSchema = z.object({ t: z.iso.datetime(), id: z.uuid() });
const pageQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(MAX_LIMIT).default(DEFAULT_LIMIT),
  cursor: z.string().optional(),
});

type Position = { t: Date; id: string };

function invalidCursor(): HttpError {
  return new HttpError(400, 'invalid_cursor', 'cursor is not one this API issued');
}

export function encodeCursor(position: Position): string {
  if (Number.isNaN(position.t.getTime())) {
    throw new RangeError(`encodeCursor: t must be a valid Date: ${String(position.t)}`);
  }
  const json = JSON.stringify({ t: position.t.toISOString(), id: position.id });
  return Buffer.from(json, 'utf8').toString('base64url');
}

export function decodeCursor(s: string): Position {
  if (!BASE64URL.test(s)) throw invalidCursor();
  let json: unknown;
  try {
    json = JSON.parse(Buffer.from(s, 'base64url').toString('utf8'));
  } catch (err) {
    if (err instanceof SyntaxError) throw invalidCursor();
    throw err;
  }
  const parsed = positionSchema.safeParse(json);
  if (!parsed.success) throw invalidCursor();
  return { t: new Date(parsed.data.t), id: parsed.data.id };
}

// Takes the raw query-string object; a bad limit throws a ZodError so it answers 400 invalid_request.
export function parsePage(query: unknown): { limit: number; after?: Position } {
  const { limit, cursor } = pageQuerySchema.parse(query);
  return cursor === undefined ? { limit } : { limit, after: decodeCursor(cursor) };
}
