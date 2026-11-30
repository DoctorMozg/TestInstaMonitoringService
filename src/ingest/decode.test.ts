import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import type { EventKind } from '#db/enums';
import type { IngestEvent } from '#jobs/ingest';
import {
  WebhookShapeError,
  canonicalJsonSha256,
  decodeStoredEntry,
  decodeStoredItem,
  decodeWebhook,
} from './decode.ts';
import { stripNul } from './nul.ts';

const ADR_0008_ROW_5_EXTERNAL_ID =
  'ADR-0008 row 5: "`external_id` is the platform id for the kinds that create an object (comment id; `mid` for `message` and `echo`) and `<event_kind>:<sha256 of the item\'s canonical JSON>` for every other kind"';
const ADR_0008_ROW_5_ECHO =
  'ADR-0008 row 5: "a read receipt or edit referencing an echoed `mid` does not block that echo\'s row"';
const ADR_0008_ROW_16_FALLBACK =
  'ADR-0008 row 16: "An item that fails decoding does not fail the request: it is written ... as `event_kind = \'other\'` with its raw item as `payload`, a `decode_error` and the hashed `external_id`"';
const ADR_0008_ROW_16_NUL =
  'ADR-0008 row 16: "Ingest strips `\\u0000` ... from every stored payload and counts each stripped item"';
const ADR_0008_ROW_16_REDECODE =
  'ADR-0008 row 16: "after a decoder fix an operator script re-decodes such rows ... under its real `external_id`"';
const ADR_0008_ROW_16_CONSTRAINT =
  'ADR-0008 row 16: "Decoding checks every value a column constraint checks, so a decoded item cannot fail a constraint"';
const WINDOW_ERROR = 'expected a time in years 2000..2100';

const U17_NOTE = 'U17: UNVERIFIED against a real payload';
const RECEIVED_AT = new Date('2026-01-01T00:00:00.000Z');
const ACCOUNT = '17841400000000001';
const FIXTURES = [
  'comment',
  'comment-reply',
  'dm',
  'echo',
  'read',
  'edit',
  'two-items',
  'batch-undecodable',
  'nul',
] as const;

type Item = Record<string, unknown>;
type Entry = { id?: unknown; time?: unknown; changes?: Item[]; messaging?: Item[] };
type Webhook = { object: string; entry: Entry[] };
type StoredPayload = { entry: { id: unknown; time: unknown }; item: Item };

function readFixture(name: string): Record<string, unknown> {
  const url = new URL(`../../tests/fixtures/webhooks/${name}.json`, import.meta.url);
  return JSON.parse(readFileSync(url, 'utf8')) as Record<string, unknown>;
}

function fixture(name: (typeof FIXTURES)[number]): Webhook {
  const raw = readFixture(name);
  return Object.fromEntries(Object.entries(raw).filter(([k]) => k !== '_note')) as Webhook;
}

function entryOf(body: Webhook): Entry {
  const entry = body.entry[0];
  if (entry === undefined) throw new Error('fixture has no entry');
  return entry;
}

function itemsOf(body: Webhook): Item[] {
  return body.entry.flatMap((e) => [...(e.changes ?? []), ...(e.messaging ?? [])]);
}

function at<T>(xs: readonly T[], i: number): T {
  const x = xs[i];
  if (x === undefined) throw new Error(`no element at index ${String(i)}`);
  return x;
}

function idSource(): { newId: () => string; issued: string[] } {
  const issued: string[] = [];
  let n = 0;
  return {
    issued,
    newId: () => {
      n += 1;
      const id = `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
      issued.push(id);
      return id;
    },
  };
}

type Decoded = { events: IngestEvent[]; decodeErrors: number; nulStripped: number };
type Redecoded = { event: IngestEvent } | { error: string };
type EntryRedecoded = { events: IngestEvent[] } | { error: string };

function decode(body: unknown): Decoded {
  return decodeWebhook(body, { receivedAt: RECEIVED_AT, newId: idSource().newId });
}

function decodeOne(name: (typeof FIXTURES)[number]): IngestEvent {
  const out = decode(fixture(name));
  expect(out.events).toHaveLength(1);
  return at(out.events, 0);
}

function storedPayload(event: IngestEvent): StoredPayload {
  return event.payload as StoredPayload;
}

function errorOf(result: Redecoded | EntryRedecoded): string {
  if (!('error' in result)) throw new Error('expected an error, got events');
  return result.error;
}

// A stored payload comes back from jsonb, so tests feed it through a JSON round trip.
function fromJsonb<T>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

function expectNoNul(events: readonly IngestEvent[]): void {
  for (const e of events) {
    const payloadJson = JSON.stringify(e.payload);
    for (const f of [e.externalId, e.senderId, e.decodeError, e.accountId, payloadJson]) {
      expect(f ?? '').not.toContain('\u0000');
    }
    // JSON.stringify escapes a left-over NUL as the six characters \u0000.
    expect(payloadJson).not.toContain('\\u0000');
  }
}

function commentAt(timestamp: unknown): Webhook {
  const body = structuredClone(fixture('comment'));
  (at(itemsOf(body), 0)['value'] as Item)['timestamp'] = timestamp;
  return body;
}

// Entries 1 and 3 are valid, the rest malformed; the sentinel text must never reach a decode_error.
function malformedBody(): { object: string; entry: unknown[] } {
  return {
    object: 'instagram',
    entry: [
      null,
      entryOf(fixture('comment')),
      { id: ACCOUNT, time: 1767225000, changes: {} },
      entryOf(fixture('dm')),
      { id: 42, time: 1767225000, messaging: 'secret entry text' },
    ],
  };
}

// A rejected time names its field and the window, never the value itself.
function expectOutOfWindow(event: IngestEvent, field: string, input: unknown): void {
  expect(event).toMatchObject({ eventKind: 'other', eventAt: RECEIVED_AT, senderId: null });
  expect(event.decodeError).toContain(field);
  expect(event.decodeError).toContain(WINDOW_ERROR);
  expect(event.decodeError).not.toContain(String(input));
}

describe('webhook fixtures', () => {
  it.each(FIXTURES)('%s carries the U17 note and parses as JSON', (name) => {
    expect(readFixture(name)['_note']).toBe(U17_NOTE);
  });
});

describe(`${ADR_0008_ROW_5_EXTERNAL_ID}; sender_id and event_at per kind`, () => {
  type Case = {
    name: (typeof FIXTURES)[number];
    kind: EventKind;
    // null: the hashed '<kind>:<sha256>' form.
    externalId: string | null;
    senderId: string | null;
    eventAt: string;
  };
  const cases: Case[] = [
    {
      name: 'comment',
      kind: 'comment',
      externalId: '18000000000000001',
      senderId: '5000000000000001',
      eventAt: '2025-12-31T23:55:00.000Z',
    },
    {
      name: 'comment-reply',
      kind: 'comment',
      externalId: '18000000000000002',
      senderId: '5000000000000002',
      eventAt: '2025-12-31T23:56:00.000Z',
    },
    {
      name: 'dm',
      kind: 'message',
      externalId: 'aWdfZAG1faXRlbToxOkRNMDAx',
      senderId: '5000000000000001',
      eventAt: '2025-12-31T23:57:00.123Z',
    },
    {
      name: 'echo',
      kind: 'echo',
      externalId: 'aWdfZAG1faXRlbToxOkVDSE8wMDE',
      senderId: null,
      eventAt: '2025-12-31T23:58:00.000Z',
    },
    {
      name: 'read',
      kind: 'other',
      externalId: null,
      senderId: null,
      eventAt: '2025-12-31T23:58:20.000Z',
    },
    {
      name: 'edit',
      kind: 'message_edit',
      externalId: null,
      senderId: null,
      eventAt: '2025-12-31T23:59:00.000Z',
    },
  ];

  it.each(cases)('$name decodes to $kind', ({ name, kind, externalId, senderId, eventAt }) => {
    const body = fixture(name);
    const entry = entryOf(body);
    const item = at(itemsOf(body), 0);
    const out = decode(body);

    expect(out.decodeErrors).toBe(0);
    expect(out.nulStripped).toBe(0);
    const event = at(out.events, 0);
    expect(event).toMatchObject({
      platform: 'instagram',
      accountId: ACCOUNT,
      eventKind: kind,
      externalId: externalId ?? `${kind}:${canonicalJsonSha256(item)}`,
      senderId,
      receivedAt: RECEIVED_AT,
      decodeError: null,
    });
    expect(event.eventAt.toISOString()).toBe(eventAt);
    // Deep equality keeps unknown Meta fields such as media_product_type in the stored item.
    expect(event.payload).toEqual({ entry: { id: entry.id, time: entry.time }, item });
  });

  it('each item of a two-item entry is its own event; an item without a time falls back to entry.time', () => {
    const body = fixture('two-items');
    const ids = idSource();
    const out: Decoded = decodeWebhook(body, { receivedAt: RECEIVED_AT, newId: ids.newId });

    expect(out.events.map((e) => [e.eventKind, e.externalId, e.eventAt.toISOString()])).toEqual([
      ['comment', '18000000000000005', '2025-12-31T23:52:00.000Z'],
      ['comment', '18000000000000006', '2025-12-31T23:50:00.000Z'],
    ]);
    const issuedForEvents = out.events.flatMap((e) => [e.id, e.jobId]);
    expect(new Set(issuedForEvents).size).toBe(4);
    expect(issuedForEvents.toSorted()).toEqual(ids.issued.toSorted());
  });
});

describe(`${ADR_0008_ROW_5_ECHO}`, () => {
  it('a read receipt of the echoed mid gets a hashed other: id distinct from the echo', () => {
    const echo = decodeOne('echo');
    const readItem = at(itemsOf(fixture('read')), 0) as { read: { mid: string } };
    const read = decodeOne('read');

    expect(readItem.read.mid).toBe(echo.externalId);
    expect(read.externalId).toMatch(/^other:[0-9a-f]{64}$/);
    expect(read.externalId).not.toBe(echo.externalId);
  });

  it('an edit gets a hashed message_edit: id distinct from the mid it edits', () => {
    const edit = decodeOne('edit');
    expect(edit.externalId).toMatch(/^message_edit:[0-9a-f]{64}$/);
    expect(edit.externalId).not.toBe(decodeOne('dm').externalId);
  });
});

describe(`${ADR_0008_ROW_16_FALLBACK}`, () => {
  it('an undecodable item becomes a fallback other row and the rest of the batch still decodes', () => {
    const body = fixture('batch-undecodable');
    const entry = entryOf(body);
    const broken = at(itemsOf(body), 0);
    const out = decode(body);

    expect(out.decodeErrors).toBe(1);
    expect(out.events).toHaveLength(2);
    const fallback = at(out.events, 0);
    expect(fallback).toMatchObject({
      accountId: ACCOUNT,
      eventKind: 'other',
      externalId: `other:${canonicalJsonSha256(broken)}`,
      senderId: null,
      eventAt: RECEIVED_AT,
      payload: { entry: { id: entry.id, time: entry.time }, item: broken },
    });
    expect(fallback.decodeError).toBeTypeOf('string');
    // decode_error describes the failure without quoting payload text.
    expect(fallback.decodeError).not.toContain('secret comment text');
    expect(at(out.events, 1)).toMatchObject({
      eventKind: 'comment',
      externalId: '18000000000000007',
      senderId: '5000000000000006',
      decodeError: null,
    });
  });

  it.each([
    ['a number', 17841400],
    ['missing', undefined],
  ])('an entry.id that is %s gives accountId null', (_label, id) => {
    const body = structuredClone(fixture('comment'));
    const entry = entryOf(body);
    if (id === undefined) delete entry.id;
    else entry.id = id;
    const out = decode(body);

    expect(out.decodeErrors).toBe(1);
    const event = at(out.events, 0);
    expect(event).toMatchObject({ accountId: null, eventKind: 'other', eventAt: RECEIVED_AT });
    expect(event.decodeError).toContain('entry.id');
  });

  it.each([
    ['wrong object', { object: 'page', entry: [] }],
    ['entry missing', { object: 'instagram' }],
    ['entry not an array', { object: 'instagram', entry: {} }],
    ['not an object', 'instagram'],
  ])('a non-Meta body (%s) throws WebhookShapeError', (_label, body) => {
    expect(() => decode(body)).toThrow(WebhookShapeError);
  });

  it('a malformed entry becomes one fallback other row and the other entries still decode', () => {
    const ids = idSource();
    const out: Decoded = decodeWebhook(malformedBody(), {
      receivedAt: RECEIVED_AT,
      newId: ids.newId,
    });

    expect(out.events).toHaveLength(5);
    expect(out.decodeErrors).toBe(3);
    expect(out.nulStripped).toBe(0);
    expect(at(out.events, 1)).toMatchObject({
      eventKind: 'comment',
      externalId: '18000000000000001',
      accountId: ACCOUNT,
      decodeError: null,
    });
    expect(at(out.events, 3)).toMatchObject({
      eventKind: 'message',
      externalId: 'aWdfZAG1faXRlbToxOkRNMDAx',
      senderId: '5000000000000001',
      decodeError: null,
    });
    for (const e of out.events) expect(e.decodeError ?? '').not.toContain('secret entry text');
    const issuedForEvents = out.events.flatMap((e) => [e.id, e.jobId]);
    expect(new Set(issuedForEvents).size).toBe(10);
    expect(issuedForEvents.toSorted()).toEqual(ids.issued.toSorted());
  });

  const malformedRows: [number, string, string | null][] = [
    [0, 'body.entry[0]', null],
    [2, 'body.entry[2].changes', ACCOUNT],
    [4, 'body.entry[4].messaging', null],
  ];
  it.each(malformedRows)(
    'malformed entry %i is stored whole with a decode_error naming %s',
    (index, path, accountId) => {
      const body = malformedBody();
      const raw = at(body.entry, index);
      const event = at(decode(body).events, index);

      expect(event).toMatchObject({
        eventKind: 'other',
        externalId: `other:${canonicalJsonSha256(raw)}`,
        accountId,
        senderId: null,
        eventAt: RECEIVED_AT,
        payload: { entry: raw, item: null },
      });
      // toMatchObject alone would accept extra payload keys.
      expect(event.payload).toEqual({ entry: raw, item: null });
      expect(event.decodeError).toContain(path);
    },
  );

  // Valid changes beside a malformed messaging are not decoded on their own: the entry stays whole.
  it('an entry with valid changes but malformed messaging gives exactly one fallback row', () => {
    const raw = {
      id: ACCOUNT,
      time: 1767225000,
      changes: [at(itemsOf(fixture('comment')), 0)],
      messaging: 'secret entry text',
    };
    const out = decode({ object: 'instagram', entry: [raw] });

    expect(out.events).toHaveLength(1);
    expect(out.decodeErrors).toBe(1);
    const event = at(out.events, 0);
    expect(event).toMatchObject({
      eventKind: 'other',
      externalId: `other:${canonicalJsonSha256(raw)}`,
      accountId: ACCOUNT,
    });
    expect(event.decodeError).toContain('body.entry[0].messaging');
    expect(event.decodeError).not.toContain('secret entry text');
    expect(event.payload).toEqual({ entry: raw, item: null });
  });
});

describe(`${ADR_0008_ROW_16_CONSTRAINT}`, () => {
  it('a comment timestamp in milliseconds becomes a fallback row and its siblings still decode', () => {
    const body = structuredClone(fixture('two-items'));
    const item = at(itemsOf(body), 0);
    (item['value'] as Item)['timestamp'] = 1767225180000;
    const out = decode(body);

    expect(out.decodeErrors).toBe(1);
    const fallback = at(out.events, 0);
    expect(fallback).toMatchObject({
      externalId: `other:${canonicalJsonSha256(item)}`,
      accountId: ACCOUNT,
    });
    expectOutOfWindow(fallback, 'value.timestamp', 1767225180000);
    const sibling = at(out.events, 1);
    expect(sibling).toMatchObject({
      eventKind: 'comment',
      externalId: '18000000000000006',
      decodeError: null,
    });
    expect(sibling.eventAt.toISOString()).toBe('2025-12-31T23:50:00.000Z');
  });

  it('an entry.time in milliseconds on an item without its own time becomes a fallback row naming entry.time', () => {
    const body = structuredClone(fixture('comment'));
    delete (at(itemsOf(body), 0)['value'] as Item)['timestamp'];
    entryOf(body).time = 1767225000000;
    const out = decode(body);

    expect(out.decodeErrors).toBe(1);
    expect(out.events).toHaveLength(1);
    const event = at(out.events, 0);
    expect(event.accountId).toBe(ACCOUNT);
    expectOutOfWindow(event, 'entry.time', 1767225000000);
  });

  it('an item with its own valid time ignores a millisecond entry.time', () => {
    const body = structuredClone(fixture('comment'));
    entryOf(body).time = 1767225000000;
    const event = at(decode(body).events, 0);

    expect(event).toMatchObject({ eventKind: 'comment', decodeError: null });
    expect(event.eventAt.toISOString()).toBe('2025-12-31T23:55:00.000Z');
  });

  it.each([
    ['a large negative value', -1e15],
    ['epoch seconds instead of milliseconds', 1767225420],
    // new Date(1e308) is Invalid Date; it must take the same window path, not a separate message.
    ['a value past the Date range', 1e308],
  ])(
    'a messaging timestamp given as %s becomes a fallback row naming item.timestamp',
    (_label, ts) => {
      const body = structuredClone(fixture('dm'));
      at(itemsOf(body), 0)['timestamp'] = ts;
      const out = decode(body);

      expect(out.decodeErrors).toBe(1);
      expectOutOfWindow(at(out.events, 0), 'item.timestamp', ts);
    },
  );

  it.each([
    [946684800, '2000-01-01T00:00:00.000Z'],
    [4133980799, '2100-12-31T23:59:59.000Z'],
    ['2000-01-01T00:00:00Z', '2000-01-01T00:00:00.000Z'],
  ])('comment time %s at the window edge is accepted', (timestamp, iso) => {
    const event = at(decode(commentAt(timestamp)).events, 0);

    expect(event).toMatchObject({ eventKind: 'comment', decodeError: null });
    expect(event.eventAt.toISOString()).toBe(iso);
  });

  it.each([946684799, 4133980800, '1999-12-31T23:59:59Z', '2101-01-01T00:00:00Z'])(
    'comment time %s just outside the window becomes a fallback row',
    (timestamp) => {
      const out = decode(commentAt(timestamp));

      expect(out.decodeErrors).toBe(1);
      expectOutOfWindow(at(out.events, 0), 'value.timestamp', timestamp);
    },
  );

  it('a comment time that is neither a string nor a number keeps the union message', () => {
    const event = at(decode(commentAt(true)).events, 0);

    expect(event.eventKind).toBe('other');
    expect(event.decodeError).toContain('expected an ISO 8601 string or epoch seconds');
    expect(event.decodeError).not.toContain(WINDOW_ERROR);
  });
});

describe(`${ADR_0008_ROW_16_NUL}`, () => {
  it('strips \\u0000 from ids, sender, decode_error and payload, counting each item once', () => {
    const out = decode(fixture('nul'));

    // Two items carry NUL (the first several times); one of them falls back.
    expect(out.nulStripped).toBe(2);
    expect(out.decodeErrors).toBe(1);
    const [clean, fallback] = [at(out.events, 0), at(out.events, 1)];
    expect(clean).toMatchObject({
      eventKind: 'comment',
      externalId: '180000000000000008',
      senderId: '5000000000000007',
    });
    expect(storedPayload(clean).item).toMatchObject({ value: { extrakey: 'kept' } });
    expect(fallback.eventKind).toBe('other');
    expect(fallback.decodeError).toMatch(/NUL stripped/);
    expectNoNul(out.events);
  });

  it('a NUL inside a malformed entry is stripped, counted once and noted in decode_error', () => {
    const raw = {
      id: `${ACCOUNT.slice(0, 5)}\u0000${ACCOUNT.slice(5)}`,
      time: 1767225000,
      changes: { text: 'a\u0000b' },
    };
    const out = decode({ object: 'instagram', entry: [raw, entryOf(fixture('comment'))] });

    // Two NULs in one entry still count as one stripped item.
    expect(out.nulStripped).toBe(1);
    expect(out.decodeErrors).toBe(1);
    const [fallback, clean] = [at(out.events, 0), at(out.events, 1)];
    expect(fallback).toMatchObject({
      eventKind: 'other',
      accountId: ACCOUNT,
      externalId: `other:${canonicalJsonSha256(stripNul(raw).value)}`,
    });
    expect(fallback.decodeError).toContain('body.entry[0].changes');
    expect(fallback.decodeError).toMatch(/; NUL stripped$/);
    expect(fallback.payload).toEqual({ entry: stripNul(raw).value, item: null });
    expect(clean).toMatchObject({ eventKind: 'comment', externalId: '18000000000000001' });
    expectNoNul(out.events);
  });
});

describe(`${ADR_0008_ROW_16_REDECODE}`, () => {
  it('decodeStoredItem on a fallback payload whose item now decodes returns the decodeWebhook event', () => {
    const fallback = at(decode(fixture('batch-undecodable')).events, 0);
    const stored = structuredClone(storedPayload(fallback));
    (stored.item['value'] as Item)['id'] = '18000000000000010';
    const direct = at(
      decode({ object: 'instagram', entry: [{ ...stored.entry, changes: [stored.item] }] }).events,
      0,
    );

    const ids = idSource();
    const result: Redecoded = decodeStoredItem(stored, {
      receivedAt: RECEIVED_AT,
      newId: ids.newId,
    });

    if (!('event' in result)) throw new Error(`expected an event, got error ${result.error}`);
    const { event } = result;
    expect(direct.eventKind).toBe('comment');
    expect(event).toMatchObject({
      externalId: direct.externalId,
      accountId: direct.accountId,
      senderId: direct.senderId,
      eventKind: direct.eventKind,
      eventAt: direct.eventAt,
    });
    expect([event.id, event.jobId].toSorted()).toEqual(ids.issued.toSorted());
  });

  it('decodeStoredItem on a still-broken item returns an error', () => {
    const fallback = at(decode(fixture('batch-undecodable')).events, 0);
    const result: Redecoded = decodeStoredItem(fallback.payload, {
      receivedAt: RECEIVED_AT,
      newId: idSource().newId,
    });
    const error = errorOf(result);
    expect(error).toBeTypeOf('string');
    expect(error).not.toBe('');
  });

  // A malformed-entry row must never re-decode as a false success.
  it.each([
    [0, 'stored.entry'],
    [2, 'item: expected an object'],
    [4, 'entry.id'],
  ])(
    'decodeStoredItem on malformed-entry row %i returns an error naming %s without issuing ids',
    (index, expected) => {
      const { payload } = at(decode(malformedBody()).events, index);
      const ids = idSource();
      const result: Redecoded = decodeStoredItem(payload, {
        receivedAt: RECEIVED_AT,
        newId: ids.newId,
      });

      expect(errorOf(result)).toContain(expected);
      expect(ids.issued).toEqual([]);
    },
  );

  it.each([
    ['an undefined item', { entry: {}, item: undefined }, 'entry.id'],
    ['no item key', { entry: {} }, 'stored.item'],
  ])(
    'decodeStoredItem with %s returns an error instead of throwing',
    (_label, stored, expected) => {
      const result: Redecoded = decodeStoredItem(stored, {
        receivedAt: RECEIVED_AT,
        newId: idSource().newId,
      });

      expect(errorOf(result)).toContain(expected);
    },
  );

  // batch-undecodable keeps its id-less comment as an item fallback inside the recovered events.
  it.each([
    ['two-items', 0],
    ['batch-undecodable', 1],
  ] as const)(
    'decodeStoredEntry on a stored %s entry that now decodes returns the events decodeWebhook gives, with the same ids',
    (name, fallbacks) => {
      const stored = fromJsonb({ entry: entryOf(fixture(name)), item: null });
      const direct = decodeWebhook(
        { object: 'instagram', entry: [stored.entry] },
        { receivedAt: RECEIVED_AT, newId: idSource().newId },
      );

      const result: EntryRedecoded = decodeStoredEntry(stored, {
        receivedAt: RECEIVED_AT,
        newId: idSource().newId,
      });

      expect(direct.events).toHaveLength(2);
      expect(direct.events.filter((e) => e.decodeError !== null)).toHaveLength(fallbacks);
      expect(result).toEqual({ events: direct.events });
    },
  );

  it.each([
    [0, 'stored.entry'],
    [2, 'stored.entry.changes'],
    [4, 'stored.entry.messaging'],
  ])(
    'decodeStoredEntry on malformed-entry row %i that is still malformed returns an error naming %s and issues no ids',
    (index, expected) => {
      const stored = fromJsonb(at(decode(malformedBody()).events, index).payload);
      const ids = idSource();

      const result: EntryRedecoded = decodeStoredEntry(stored, {
        receivedAt: RECEIVED_AT,
        newId: ids.newId,
      });

      const error = errorOf(result);
      expect(error).toContain(expected);
      expect(error).not.toContain('secret entry text');
      expect(ids.issued).toEqual([]);
    },
  );

  // An item row goes through decodeStoredItem; accepting it here would re-ingest a whole entry.
  it('decodeStoredEntry refuses an item-row payload', () => {
    const fallback = at(decode(fixture('batch-undecodable')).events, 0);
    const ids = idSource();

    const result: EntryRedecoded = decodeStoredEntry(fromJsonb(fallback.payload), {
      receivedAt: RECEIVED_AT,
      newId: ids.newId,
    });

    expect(errorOf(result)).toContain('stored.item');
    expect(ids.issued).toEqual([]);
  });

  // A malformed entry always has changes or messaging present, so a row with neither is an item row.
  it('decodeStoredEntry refuses an entry with neither changes nor messaging, so an item row with a null item is not reported as recovered', () => {
    const bare = { entry: { id: ACCOUNT, time: 1767225000 }, item: null };
    const bareIds = idSource();

    const bareResult: EntryRedecoded = decodeStoredEntry(bare, {
      receivedAt: RECEIVED_AT,
      newId: bareIds.newId,
    });

    expect(errorOf(bareResult)).toContain('stored.entry');
    expect(errorOf(bareResult)).not.toContain(ACCOUNT);
    expect(bareIds.issued).toEqual([]);

    const nullChange = decode({
      object: 'instagram',
      entry: [{ id: ACCOUNT, time: 1767225000, changes: [null] }],
    });
    const stored = fromJsonb(at(nullChange.events, 0).payload);
    const ids = idSource();

    const asItem: Redecoded = decodeStoredItem(stored, {
      receivedAt: RECEIVED_AT,
      newId: ids.newId,
    });
    const asEntry: EntryRedecoded = decodeStoredEntry(stored, {
      receivedAt: RECEIVED_AT,
      newId: ids.newId,
    });

    expect('error' in asItem).toBe(true);
    expect(errorOf(asEntry)).toContain('stored.entry');
    expect(errorOf(asEntry)).not.toContain(ACCOUNT);
    expect(ids.issued).toEqual([]);
  });

  it('decodeStoredEntry on an entry with empty changes returns no events, as decodeWebhook does', () => {
    const ids = idSource();

    const result: EntryRedecoded = decodeStoredEntry(
      { entry: { id: ACCOUNT, time: 1767225000, changes: [] }, item: null },
      { receivedAt: RECEIVED_AT, newId: ids.newId },
    );

    expect(result).toEqual({ events: [] });
    expect(ids.issued).toEqual([]);
  });
});

describe('canonicalJsonSha256 and stripNul', () => {
  it('hashes sorted-key, whitespace-free JSON, independent of key order', () => {
    const expected = createHash('sha256').update('{"a":[1,{"c":3,"d":2}],"b":"x"}').digest('hex');
    expect(canonicalJsonSha256({ b: 'x', a: [1, { d: 2, c: 3 }] })).toBe(expected);
    expect(canonicalJsonSha256({ a: [1, { c: 3, d: 2 }], b: 'x' })).toBe(expected);
  });

  it('hashes undefined like null instead of throwing', () => {
    const nullHash = createHash('sha256').update('null').digest('hex');
    expect(canonicalJsonSha256(null)).toBe(nullHash);
    expect(canonicalJsonSha256(undefined)).toBe(nullHash);
  });

  it('stripNul removes \\u0000 from nested strings and keys', () => {
    expect(stripNul({ 'k\u0000ey': ['a\u0000b', { n: 1, s: '\u0000' }] })).toEqual({
      value: { key: ['ab', { n: 1, s: '' }] },
      stripped: true,
    });
    expect(stripNul({ a: ['b', 1, null] })).toEqual({
      value: { a: ['b', 1, null] },
      stripped: false,
    });
  });
});
