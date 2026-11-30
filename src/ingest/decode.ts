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

const platformId = z.string().min(1);

const epoch = (unitMs: number) =>
  z
    .number()
    .transform((n) => new Date(n * unitMs))
    .refine((d) => !Number.isNaN(d.getTime()), { error: 'epoch out of range' });

const epochSeconds = epoch(1000);
const epochMs = epoch(1);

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
    timestamp: z
      .union([isoTimestamp, epochSeconds], {
        error: 'expected an ISO 8601 string or epoch seconds',
      })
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

// A missing or unreadable entry.id or entry.time turns the entry's items into fallback rows, not a 400.
const entryHead = { id: z.unknown().optional(), time: z.unknown().optional() };
const entrySchema = z.object({
  ...entryHead,
  changes: z.array(z.unknown()).optional(),
  messaging: z.array(z.unknown()).optional(),
});
const webhookSchema = z.object({ object: z.literal('instagram'), entry: z.array(entrySchema) });
const storedSchema = z.object({ entry: z.object(entryHead), item: z.unknown() });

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

function decodeFields(
  raw: StoredItem,
  receivedAt: Date,
): { fields: EventFields; stripped: boolean } {
  const { value: stored, stripped } = stripNul(raw);
  const { id, time } = stored.entry;
  const accountId = typeof id === 'string' && id !== '' ? id : null;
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

export function decodeWebhook(
  body: unknown,
  opts: DecodeOptions,
): { events: IngestEvent[]; decodeErrors: number; nulStripped: number } {
  const parsed = webhookSchema.safeParse(body);
  if (!parsed.success) throw new WebhookShapeError(describeIssues(parsed.error, 'body'));
  const events: IngestEvent[] = [];
  let decodeErrors = 0;
  let nulStripped = 0;
  for (const entry of parsed.data.entry) {
    for (const item of [...(entry.changes ?? []), ...(entry.messaging ?? [])]) {
      const { fields, stripped } = decodeFields(
        { entry: { id: entry.id, time: entry.time }, item },
        opts.receivedAt,
      );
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
