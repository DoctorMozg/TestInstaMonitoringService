import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import type { EventKind } from '#db/enums';
import type { IngestEvent } from '#jobs/ingest';
import {
  WebhookShapeError,
  canonicalJsonSha256,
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
    for (const e of out.events) {
      const payloadJson = JSON.stringify(e.payload);
      for (const f of [e.externalId, e.senderId ?? '', e.decodeError ?? '', payloadJson]) {
        expect(f).not.toContain('\u0000');
      }
      // JSON.stringify escapes a left-over NUL as the six characters \u0000.
      expect(payloadJson).not.toContain('\\u0000');
    }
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
    if (!('error' in result)) throw new Error('expected an error, got an event');
    expect(result.error).toBeTypeOf('string');
    expect(result.error).not.toBe('');
  });
});

describe('canonicalJsonSha256 and stripNul', () => {
  it('hashes sorted-key, whitespace-free JSON, independent of key order', () => {
    const expected = createHash('sha256').update('{"a":[1,{"c":3,"d":2}],"b":"x"}').digest('hex');
    expect(canonicalJsonSha256({ b: 'x', a: [1, { d: 2, c: 3 }] })).toBe(expected);
    expect(canonicalJsonSha256({ a: [1, { c: 3, d: 2 }], b: 'x' })).toBe(expected);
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
