import { createHash } from 'node:crypto';
import { z } from 'zod';
import type { EventKind } from '#db/enums';
import type { IngestEvent } from '#jobs/ingest';
import { stripNul } from './nul.ts';

export class WebhookShapeError extends Error {
  override name = 'WebhookShapeError';
}

type DecodeOptions = { receivedAt: Date; newId: () => string };
type StoredItem = { entry: { id: unknown; time: unknown }; item: unknown };
type EventFields = Omit<IngestEvent, 'id' | 'jobId'>;
type Ids = { eventKind: EventKind; externalId: string; senderId: string | null };
type ItemResult = (Ids & { ownTime: Date | undefined }) | { error: string };
type DecodedFields = { fields: EventFields; stripped: boolean };

const platformId = z.string().min(1);

// JSON.stringify writes years past 9999 as +0YYYYY, which the ingest CTE cannot parse;
// the window also turns ms-read-as-seconds into a fallback row.
const EARLIEST_EVENT_MS = Date.UTC(2000, 0, 1);
const LATEST_EVENT_MS = Date.UTC(2101, 0, 1);
const inWindow = (d: Date): boolean =>
  d.getTime() >= EARLIEST_EVENT_MS && d.getTime() < LATEST_EVENT_MS;
const OUT_OF_WINDOW = { error: 'expected a time in years 2000..2100' };

const epoch = (unitMs: number) => z.number().transform((n) => new Date(n * unitMs));
const epochSeconds = epoch(1000).refine(inWindow, OUT_OF_WINDOW);
const epochMs = epoch(1).refine(inWindow, OUT_OF_WINDOW);

// Graph API style offsets come without a colon (+0000); ISO 8601 allows both, Zod's RFC 3339 check only one.
const isoTimestamp = z
  .string()
  .transform((s) => s.replace(/([+-]\d{2})(\d{2})$/, '$1:$2'))
  .pipe(z.iso.datetime({ offset: true }))
  .transform((s) => new Date(s));

const commentSchema = z.object({
  value: z.object({
    id: platformId,
    from: z.object({ id: platformId }),
    // The window refine sits outside the union so its message is not replaced by the union's.
    timestamp: z
      .union([isoTimestamp, epoch(1000)], {
        error: 'expected an ISO 8601 string or epoch seconds',
      })
      .refine(inWindow, OUT_OF_WINDOW)
      .optional(),
  }),
});
const messageSchema = z.object({
  sender: z.object({ id: platformId }),
  timestamp: epochMs.optional(),
  message: z.object({ mid: platformId }),
});
const echoSchema = z.object({
  timestamp: epochMs.optional(),
  message: z.object({ mid: platformId }),
});
const messagingOtherSchema = z.object({ timestamp: epochMs.optional() });

// Entries are parsed one at a time, so a malformed entry becomes one fallback row and its siblings
// still ingest; a missing or unreadable entry.id or entry.time only turns its items into fallbacks.
const entryHead = { id: z.unknown().optional(), time: z.unknown().optional() };
const entrySchema = z.object({
  ...entryHead,
  changes: z.array(z.unknown()).optional(),
  messaging: z.array(z.unknown()).optional(),
});
const webhookSchema = z.object({ object: z.literal('instagram'), entry: z.array(z.unknown()) });
const storedSchema = z.object({ entry: z.object(entryHead), item: z.unknown() });
const storedEntrySchema = z.object({ entry: z.unknown(), item: z.null() });

// Issue paths come from schema keys and array indexes and Zod 4 messages carry no input values,
// so the text never quotes payload content.
function describeIssues(error: z.ZodError, root: string): string {
  return error.issues
    .map((issue) => {
      const path = issue.path
        .map((p) => (typeof p === 'number' ? `[${String(p)}]` : `.${String(p)}`))
        .join('');
      return `${root}${path}: ${issue.message}`;
    })
    .join('; ');
}

function canonicalJson(value: unknown): string {
  // Top-level undefined hashes like null, as undefined array slots already do; update() rejects undefined.
  if (value === undefined) return 'null';
  if (Array.isArray(value)) return `[${value.map((v) => canonicalJson(v ?? null)).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    const fields = Object.entries(value)
      .filter(([, v]) => v !== undefined)
      .toSorted(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v)}`);
    return `{${fields.join(',')}}`;
  }
  return JSON.stringify(value);
}

export function canonicalJsonSha256(value: unknown): string {
  return createHash('sha256').update(canonicalJson(value), 'utf8').digest('hex');
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === 'object' && !Array.isArray(v);
}

function readAccountId(id: unknown): string | null {
  return typeof id === 'string' && id !== '' ? id : null;
}

function hashed(eventKind: EventKind, item: unknown, ownTime: Date | undefined): ItemResult {
  return {
    eventKind,
    externalId: `${eventKind}:${canonicalJsonSha256(item)}`,
    senderId: null,
    ownTime,
  };
}

// Kind comes from the item's shape alone, so a stored payload re-decodes exactly as it did on arrival.
function decodeItem(item: unknown): ItemResult {
  if (!isRecord(item)) return { error: 'item: expected an object' };
  if (typeof item['field'] === 'string') {
    if (item['field'] !== 'comments') return hashed('other', item, undefined);
    const r = commentSchema.safeParse(item);
    if (!r.success) return { error: describeIssues(r.error, 'item') };
    const { value } = r.data;
    return {
      eventKind: 'comment',
      externalId: value.id,
      senderId: value.from.id,
      ownTime: value.timestamp,
    };
  }
  if ('message' in item) {
    const message = item['message'];
    if (isRecord(message) && message['is_echo'] === true) {
      const r = echoSchema.safeParse(item);
      if (!r.success) return { error: describeIssues(r.error, 'item') };
      return {
        eventKind: 'echo',
        externalId: r.data.message.mid,
        senderId: null,
        ownTime: r.data.timestamp,
      };
    }
    const r = messageSchema.safeParse(item);
    if (!r.success) return { error: describeIssues(r.error, 'item') };
    return {
      eventKind: 'message',
      externalId: r.data.message.mid,
      senderId: r.data.sender.id,
      ownTime: r.data.timestamp,
    };
  }
  const r = messagingOtherSchema.safeParse(item);
  if (!r.success) return { error: describeIssues(r.error, 'item') };
  return hashed('message_edit' in item ? 'message_edit' : 'other', item, r.data.timestamp);
}

function decodeEntryItem(
  accountId: string | null,
  time: unknown,
  item: unknown,
): (Ids & { eventAt: Date }) | { error: string } {
  if (accountId === null) return { error: 'entry.id: expected a non-empty string' };
  const result = decodeItem(item);
  if ('error' in result) return result;
  const { ownTime, ...ids } = result;
  if (ownTime !== undefined) return { ...ids, eventAt: ownTime };
  const fallback = epochSeconds.safeParse(time);
  if (!fallback.success) return { error: describeIssues(fallback.error, 'entry.time') };
  return { ...ids, eventAt: fallback.data };
}

function decodeFields(raw: StoredItem, receivedAt: Date): DecodedFields {
  const { value: stored, stripped } = stripNul(raw);
  const { id, time } = stored.entry;
  const accountId = readAccountId(id);
  const common = { platform: 'instagram', accountId, receivedAt, payload: stored } as const;
  const decoded = decodeEntryItem(accountId, time, stored.item);
  if (!('error' in decoded)) {
    return { fields: { ...common, ...decoded, decodeError: null }, stripped };
  }
  const fields: EventFields = {
    ...common,
    eventKind: 'other',
    externalId: `other:${canonicalJsonSha256(stored.item)}`,
    eventAt: receivedAt,
    senderId: null,
    decodeError: stripped ? `${decoded.error}; NUL stripped` : decoded.error,
  };
  return { fields, stripped };
}

// Stored as { entry, item: null } so decodeStoredEntry can re-decode the whole entry later.
function decodeMalformedEntry(raw: unknown, error: string, receivedAt: Date): DecodedFields {
  const { value: entry, stripped } = stripNul(raw);
  const fields: EventFields = {
    platform: 'instagram',
    accountId: isRecord(entry) ? readAccountId(entry['id']) : null,
    eventKind: 'other',
    externalId: `other:${canonicalJsonSha256(entry)}`,
    eventAt: receivedAt,
    receivedAt,
    senderId: null,
    payload: { entry, item: null },
    decodeError: stripped ? `${error}; NUL stripped` : error,
  };
  return { fields, stripped };
}

function decodeEntry(
  raw: unknown,
  root: string,
  receivedAt: Date,
): DecodedFields[] | { error: string } {
  const entry = entrySchema.safeParse(raw);
  if (!entry.success) return { error: describeIssues(entry.error, root) };
  const { id, time, changes = [], messaging = [] } = entry.data;
  return [...changes, ...messaging].map((item) =>
    decodeFields({ entry: { id, time }, item }, receivedAt),
  );
}

export function decodeWebhook(
  body: unknown,
  opts: DecodeOptions,
): { events: IngestEvent[]; decodeErrors: number; nulStripped: number } {
  const parsed = webhookSchema.safeParse(body);
  if (!parsed.success) throw new WebhookShapeError(describeIssues(parsed.error, 'body'));
  const events: IngestEvent[] = [];
  let decodeErrors = 0;
  let nulStripped = 0;
  for (const [i, raw] of parsed.data.entry.entries()) {
    const decoded = decodeEntry(raw, `body.entry[${String(i)}]`, opts.receivedAt);
    const results = Array.isArray(decoded)
      ? decoded
      : [decodeMalformedEntry(raw, decoded.error, opts.receivedAt)];
    for (const { fields, stripped } of results) {
      if (fields.decodeError !== null) decodeErrors += 1;
      if (stripped) nulStripped += 1;
      events.push({ id: opts.newId(), jobId: opts.newId(), ...fields });
    }
  }
  return { events, decodeErrors, nulStripped };
}

export function decodeStoredItem(
  stored: unknown,
  opts: DecodeOptions,
): { event: IngestEvent } | { error: string } {
  const parsed = storedSchema.safeParse(stored);
  if (!parsed.success) return { error: describeIssues(parsed.error, 'stored') };
  const { entry, item } = parsed.data;
  const { fields } = decodeFields(
    { entry: { id: entry.id, time: entry.time }, item },
    opts.receivedAt,
  );
  if (fields.decodeError !== null) return { error: fields.decodeError };
  return { event: { id: opts.newId(), jobId: opts.newId(), ...fields } };
}

export function decodeStoredEntry(
  stored: unknown,
  opts: DecodeOptions,
): { events: IngestEvent[] } | { error: string } {
  const parsed = storedEntrySchema.safeParse(stored);
  if (!parsed.success) return { error: describeIssues(parsed.error, 'stored') };
  const { entry } = parsed.data;
  // An item row whose item was null also stores item: null; decodeEntry would read its entry
  // as empty and report a false recovery.
  if (isRecord(entry) && entry['changes'] === undefined && entry['messaging'] === undefined) {
    return { error: 'stored.entry: expected changes or messaging' };
  }
  const decoded = decodeEntry(entry, 'stored.entry', opts.receivedAt);
  if (!Array.isArray(decoded)) return decoded;
  return {
    events: decoded.map(({ fields }) => ({ id: opts.newId(), jobId: opts.newId(), ...fields })),
  };
}
