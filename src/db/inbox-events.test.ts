import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { sql, type Insertable } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { withTx, type Tx } from './connection.ts';
import type { RoutingOutcome } from './enums.ts';
import {
  getInboxEvent,
  listDecodeFallbackRows,
  listInboxEvents,
  listUnmatchedFromSender,
  markRouted,
  type InboxEventRecord,
} from './inbox-events.ts';
import { claimMatchingEcho, insertEcho } from './outbound-echoes.ts';
import type { InboxEvents } from './types.ts';

const ADR_0008_ROW_5_ROUTED =
  'ADR-0008 row 5: "`routed_at timestamptz NULL`, set by the router when it finishes the event whatever the outcome, so null means "not yet routed""';
const ADR_0002_REROUTE =
  'ADR-0002: "`reroute_unmatched` replays `unmatched` DMs from the bound IGSID in Meta timestamp order, only those at or after the prompt\'s accepted time"';
const ADR_0008_ROW_18 =
  'ADR-0008 rows 13 and 18: "`GET /inbox-events?outcome&cursor&limit`" ... "`(account_id, routing_outcome, received_at DESC, id DESC)` for pages filtered by `outcome`, and `(account_id, received_at DESC, id DESC)` for unfiltered pages"';
const ADR_0008_ROW_16 =
  'ADR-0008 row 16: "An item that fails decoding" ... "is written in the same statement as `event_kind = \'other\'` with its raw item as `payload`, a `decode_error` and the hashed `external_id`"';
const ADR_0005_ECHO_RECONCILE =
  'ADR-0005: "echo with `recipient_igsid` = run\'s contact, same text hash, `sent_at >= started_at - 5 s`, unclaimed; claim it by setting `claimed_by_step_execution_id` (unique)"';
const ADR_0005_OTHER_LEAD =
  'ADR-0005 Confirmation: "Another lead\'s identical echo during the 60 s window does not satisfy this send"';
const ADR_0005_ECHO_MID_UNIQUE =
  'ADR-0005: "The router stores `is_echo` events only in `outbound_echoes(mid UNIQUE, ...)`"';

const T0 = new Date('2026-03-01T12:00:00.000Z');
const SECOND_MS = 1_000;
const MINUTE_MS = 60_000;
const ACCT = 'acct-1';
const OTHER_ACCT = 'acct-2';
const SENDER = 'igsid-1';
const OTHER_SENDER = 'igsid-2';
const HASH = 'sha256:aaa';
const OTHER_HASH = 'sha256:bbb';

function at(ms: number): Date {
  return new Date(T0.getTime() + ms);
}

let tdb: TestDatabase;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

// Inserts into inbox_events belong to jobs/ingest, so the tests seed rows directly.
async function seedEvent(over: Partial<Insertable<InboxEvents>> = {}): Promise<string> {
  const id = over.id ?? randomUUID();
  await tdb.sql
    .insertInto('inbox_events')
    .values({
      platform: 'instagram',
      account_id: ACCT,
      event_kind: 'message',
      external_id: randomUUID(),
      event_at: T0,
      received_at: T0,
      sender_id: SENDER,
      payload: { text: 'hello' },
      routing_outcome: null,
      routed_at: null,
      redacted_at: null,
      decode_error: null,
      ...over,
      id,
    })
    .execute();
  return id;
}

function read(id: string): Promise<InboxEventRecord | null> {
  return inTx((tx) => getInboxEvent(tx, id));
}

// Ids sorted the way Postgres orders uuid, which matches lowercase hex string order.
function sortedIds(n: number): string[] {
  return Array.from({ length: n }, () => randomUUID()).sort();
}

function idsOf(rows: readonly InboxEventRecord[]): string[] {
  return rows.map((r) => r.id);
}

describe('getInboxEvent', () => {
  it('getInboxEvent returns every column as a camelCase record with Date times', async () => {
    const id = await seedEvent({
      account_id: ACCT,
      event_kind: 'comment',
      external_id: 'c-17',
      event_at: at(-MINUTE_MS),
      received_at: T0,
      sender_id: SENDER,
      payload: { field: 'comments', value: { text: 'pricing' } },
      routing_outcome: 'started',
      routed_at: at(SECOND_MS),
      redacted_at: at(2 * SECOND_MS),
      decode_error: null,
    });

    const expected: InboxEventRecord = {
      id,
      platform: 'instagram',
      accountId: ACCT,
      eventKind: 'comment',
      externalId: 'c-17',
      eventAt: at(-MINUTE_MS),
      receivedAt: T0,
      senderId: SENDER,
      payload: { field: 'comments', value: { text: 'pricing' } },
      routingOutcome: 'started',
      routedAt: at(SECOND_MS),
      redactedAt: at(2 * SECOND_MS),
      decodeError: null,
    };
    expect(await read(id)).toEqual(expected);
  });

  it('getInboxEvent keeps the nulls of a decode-fallback row with no account or sender', async () => {
    const id = await seedEvent({
      account_id: null,
      event_kind: 'other',
      external_id: 'other:abc',
      sender_id: null,
      payload: { raw: true },
      decode_error: 'entry.id missing',
    });

    expect(await read(id)).toMatchObject({
      accountId: null,
      senderId: null,
      routingOutcome: null,
      routedAt: null,
      redactedAt: null,
      decodeError: 'entry.id missing',
    });
  });

  it('getInboxEvent returns null for an unknown id', async () => {
    expect(await read(randomUUID())).toBeNull();
  });
});

describe(`${ADR_0008_ROW_5_ROUTED}`, () => {
  it('markRouted records the outcome and sets routed_at = now', async () => {
    const id = await seedEvent();

    await inTx((tx) => markRouted(tx, { id, outcome: 'no_match', now: at(MINUTE_MS) }));

    expect(await read(id)).toMatchObject({ routingOutcome: 'no_match', routedAt: at(MINUTE_MS) });
  });

  it('markRouted with a null outcome leaves routing_outcome null and still sets routed_at', async () => {
    const id = await seedEvent({ event_kind: 'other' });

    await inTx((tx) => markRouted(tx, { id, outcome: null, now: at(MINUTE_MS) }));

    expect(await read(id)).toMatchObject({ routingOutcome: null, routedAt: at(MINUTE_MS) });
  });

  it('markRouted touches only the given row', async () => {
    const id = await seedEvent();
    const other = await seedEvent();

    await inTx((tx) => markRouted(tx, { id, outcome: 'started', now: at(MINUTE_MS) }));

    expect(await read(other)).toMatchObject({ routingOutcome: null, routedAt: null });
  });
});

describe(`${ADR_0002_REROUTE}`, () => {
  const query = {
    platform: 'instagram',
    accountId: ACCT,
    senderId: SENDER,
    eventAtFrom: T0,
  } as const;

  function list(): Promise<InboxEventRecord[]> {
    return inTx((tx) => listUnmatchedFromSender(tx, query));
  }

  it("lists the sender's unmatched rows ordered by event_at, then id", async () => {
    const [tieLow = '', tieHigh = ''] = sortedIds(2);
    // Inserted out of order so received_at and insert order cannot fake the expected order.
    const late = await seedEvent({ routing_outcome: 'unmatched', event_at: at(3 * MINUTE_MS) });
    await seedEvent({ id: tieHigh, routing_outcome: 'unmatched', event_at: at(MINUTE_MS) });
    const first = await seedEvent({
      routing_outcome: 'unmatched',
      event_at: T0,
      received_at: at(10 * MINUTE_MS),
    });
    await seedEvent({ id: tieLow, routing_outcome: 'unmatched', event_at: at(MINUTE_MS) });

    expect(idsOf(await list())).toEqual([first, tieLow, tieHigh, late]);
  });

  it.each<[string, Partial<Insertable<InboxEvents>>]>([
    ['an event_at before eventAtFrom', { routing_outcome: 'unmatched', event_at: at(-1) }],
    ['another sender', { routing_outcome: 'unmatched', sender_id: OTHER_SENDER }],
    ['another account', { routing_outcome: 'unmatched', account_id: OTHER_ACCT }],
    ['another platform', { routing_outcome: 'unmatched', platform: 'facebook' }],
    ['the answered outcome', { routing_outcome: 'answered' }],
    ['a row not yet routed', { routing_outcome: null }],
  ])('leaves out a row with %s', async (_, over) => {
    const kept = await seedEvent({ routing_outcome: 'unmatched' });
    await seedEvent(over);

    expect(idsOf(await list())).toEqual([kept]);
  });

  it('returns each unmatched row as the full record getInboxEvent returns', async () => {
    const id = await seedEvent({ routing_outcome: 'unmatched', payload: { text: 'a@b.c' } });

    const rows = await list();

    expect(rows).toEqual([await read(id)]);
  });

  it('returns an empty list when the sender has no unmatched rows', async () => {
    await seedEvent({ routing_outcome: 'started' });

    expect(await list()).toEqual([]);
  });
});

describe(`${ADR_0008_ROW_18}`, () => {
  type Seeded = { id: string; receivedAt: Date; outcome: RoutingOutcome | null };

  // Six rows of ACCT with a received_at tie, plus noise of another account.
  async function seedPageRows(): Promise<Seeded[]> {
    const [tieLow = '', tieHigh = ''] = sortedIds(2);
    const specs: [string | undefined, Date, RoutingOutcome | null][] = [
      [undefined, at(1 * MINUTE_MS), 'no_match'],
      [tieHigh, at(3 * MINUTE_MS), 'unmatched'],
      [undefined, at(5 * MINUTE_MS), 'unmatched'],
      [tieLow, at(3 * MINUTE_MS), 'no_match'],
      [undefined, at(2 * MINUTE_MS), 'unmatched'],
      [undefined, at(4 * MINUTE_MS), null],
    ];
    const seeded: Seeded[] = [];
    for (const [id, receivedAt, outcome] of specs) {
      const seededId = await seedEvent({
        ...(id === undefined ? {} : { id }),
        received_at: receivedAt,
        routing_outcome: outcome,
      });
      seeded.push({ id: seededId, receivedAt, outcome });
    }
    const noise = { account_id: OTHER_ACCT } as const;
    await seedEvent({ ...noise, received_at: at(6 * MINUTE_MS), routing_outcome: 'unmatched' });
    await seedEvent({ ...noise, received_at: at(1 * MINUTE_MS), routing_outcome: 'no_match' });
    return seeded;
  }

  // The expected order, computed independently of the query: received_at desc, then id desc.
  function newestFirst(rows: Seeded[]): string[] {
    return [...rows]
      .sort((a, b) => b.receivedAt.getTime() - a.receivedAt.getTime() || (a.id < b.id ? 1 : -1))
      .map((r) => r.id);
  }

  async function pageThrough(
    outcome: RoutingOutcome | undefined,
    limit: number,
  ): Promise<string[][]> {
    const pages: string[][] = [];
    let after: { receivedAt: Date; id: string } | undefined;
    for (let i = 0; i < 10; i++) {
      const page = await inTx((tx) =>
        listInboxEvents(tx, {
          accountId: ACCT,
          limit,
          ...(outcome === undefined ? {} : { outcome }),
          ...(after === undefined ? {} : { after }),
        }),
      );
      pages.push(idsOf(page));
      const last = page.at(-1);
      if (page.length < limit || last === undefined) return pages;
      after = { receivedAt: last.receivedAt, id: last.id };
    }
    throw new Error('listInboxEvents did not run out of rows within 10 pages');
  }

  it('unfiltered pages walk the account newest first, ties on received_at broken by id', async () => {
    const seeded = await seedPageRows();
    const expected = newestFirst(seeded);

    const pages = await pageThrough(undefined, 4);

    expect(pages).toEqual([expected.slice(0, 4), expected.slice(4)]);
  });

  it('a page boundary inside a received_at tie neither repeats nor skips a row', async () => {
    const seeded = await seedPageRows();
    const expected = newestFirst(seeded);

    const pages = await pageThrough(undefined, 3);

    expect(pages).toEqual([expected.slice(0, 3), expected.slice(3, 6), []]);
  });

  it('pages filtered by outcome list only that outcome of the account', async () => {
    const seeded = await seedPageRows();
    const expected = newestFirst(seeded.filter((r) => r.outcome === 'unmatched'));

    const pages = await pageThrough('unmatched', 2);

    expect(expected).toHaveLength(3);
    expect(pages).toEqual([expected.slice(0, 2), expected.slice(2)]);
  });

  it('filtered pages of one row cross a received_at tie inside the outcome', async () => {
    const [low = '', middle = '', high = ''] = sortedIds(3);
    const tie = at(3 * MINUTE_MS);
    await seedEvent({ id: low, received_at: tie, routing_outcome: 'unmatched' });
    // A row of another outcome inside the tie, between the two unmatched ids.
    await seedEvent({ id: middle, received_at: tie, routing_outcome: 'no_match' });
    await seedEvent({ id: high, received_at: tie, routing_outcome: 'unmatched' });
    const older = await seedEvent({ received_at: at(2 * MINUTE_MS), routing_outcome: 'unmatched' });

    const pages = await pageThrough('unmatched', 1);

    expect(pages).toEqual([[high], [low], [older], []]);
  });

  it('the limit caps the first page', async () => {
    const seeded = await seedPageRows();

    const page = await inTx((tx) => listInboxEvents(tx, { accountId: ACCT, limit: 1 }));

    expect(idsOf(page)).toEqual(newestFirst(seeded).slice(0, 1));
  });

  it('keyset pages stay stable when a newer row is inserted between pages', async () => {
    const seeded = await seedPageRows();
    const expected = newestFirst(seeded);
    const first = await inTx((tx) => listInboxEvents(tx, { accountId: ACCT, limit: 3 }));
    const last = first.at(-1);
    if (last === undefined) throw new Error('first page was empty');

    await seedEvent({ received_at: at(30 * MINUTE_MS) });
    const second = await inTx((tx) =>
      listInboxEvents(tx, {
        accountId: ACCT,
        limit: 3,
        after: { receivedAt: last.receivedAt, id: last.id },
      }),
    );

    expect(idsOf(second)).toEqual(expected.slice(3, 6));
  });

  it('an account with no rows gets an empty page', async () => {
    await seedPageRows();

    expect(await inTx((tx) => listInboxEvents(tx, { accountId: 'acct-none', limit: 10 }))).toEqual(
      [],
    );
  });
});

describe(`${ADR_0008_ROW_16}`, () => {
  async function seedFallbackRows(): Promise<{ early: string; late: string; clean: string }> {
    const early = await seedEvent({
      account_id: null,
      event_kind: 'other',
      received_at: at(-10 * MINUTE_MS),
      decode_error: 'bad timestamp',
    });
    const late = await seedEvent({
      event_kind: 'other',
      received_at: at(10 * MINUTE_MS),
      decode_error: 'unknown field',
    });
    const clean = await seedEvent({ received_at: at(10 * MINUTE_MS) });
    return { early, late, clean };
  }

  function sortedIdsOf(rows: readonly InboxEventRecord[]): string[] {
    return idsOf(rows).sort();
  }

  it('listDecodeFallbackRows returns only rows with a non-null decode_error', async () => {
    const { early, late } = await seedFallbackRows();

    const rows = await inTx((tx) => listDecodeFallbackRows(tx, {}));

    expect(sortedIdsOf(rows)).toEqual([early, late].sort());
    expect(rows.every((r) => r.decodeError !== null)).toBe(true);
  });

  it('receivedFrom narrows the rows to those received from then on', async () => {
    const { late } = await seedFallbackRows();

    const rows = await inTx((tx) => listDecodeFallbackRows(tx, { receivedFrom: T0 }));

    expect(sortedIdsOf(rows)).toEqual([late]);
  });

  it('receivedFrom is inclusive: a row received exactly then is listed', async () => {
    await seedFallbackRows();
    const exact = await seedEvent({ event_kind: 'other', received_at: T0, decode_error: 'bad' });

    const rows = await inTx((tx) => listDecodeFallbackRows(tx, { receivedFrom: T0 }));

    expect(sortedIdsOf(rows)).toContain(exact);
  });

  it('ids narrows the rows to those ids, still skipping rows that decoded', async () => {
    const { early, clean } = await seedFallbackRows();

    const rows = await inTx((tx) => listDecodeFallbackRows(tx, { ids: [early, clean] }));

    expect(sortedIdsOf(rows)).toEqual([early]);
  });

  it('receivedFrom and ids together apply both filters', async () => {
    const { early, late } = await seedFallbackRows();

    const rows = await inTx((tx) =>
      listDecodeFallbackRows(tx, { receivedFrom: T0, ids: [early, late] }),
    );

    expect(sortedIdsOf(rows)).toEqual([late]);
  });
});

describe(`${ADR_0005_ECHO_MID_UNIQUE}`, () => {
  it('insertEcho with a mid already stored keeps the first row (ON CONFLICT (mid) DO NOTHING)', async () => {
    await inTx((tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        mid: 'm-1',
        accountId: ACCT,
        recipientIgsid: SENDER,
        textHash: HASH,
        sentAt: T0,
      }),
    );

    await inTx((tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        mid: 'm-1',
        accountId: ACCT,
        recipientIgsid: OTHER_SENDER,
        textHash: OTHER_HASH,
        sentAt: at(MINUTE_MS),
      }),
    );

    const rows = await tdb.sql.selectFrom('outbound_echoes').selectAll().execute();
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      mid: 'm-1',
      account_id: ACCT,
      recipient_igsid: SENDER,
      text_hash: HASH,
      sent_at: T0,
      claimed_by_step_execution_id: null,
    });
  });
});

describe(`${ADR_0005_ECHO_RECONCILE}`, () => {
  type EchoOver = Partial<{
    mid: string;
    accountId: string;
    recipientIgsid: string;
    textHash: string;
    sentAt: Date;
  }>;

  async function echo(over: EchoOver = {}): Promise<string> {
    const mid = over.mid ?? `m-${randomUUID()}`;
    await inTx((tx) =>
      insertEcho(tx, {
        id: randomUUID(),
        accountId: ACCT,
        recipientIgsid: SENDER,
        textHash: HASH,
        sentAt: T0,
        ...over,
        mid,
      }),
    );
    return mid;
  }

  // The caller passes sentAtFrom = started_at - 5 s.
  const SENT_AT_FROM = at(-5 * SECOND_MS);

  function claim(stepExecutionId: string, tx?: Tx): Promise<{ mid: string } | null> {
    const params = {
      accountId: ACCT,
      recipientIgsid: SENDER,
      textHash: HASH,
      sentAtFrom: SENT_AT_FROM,
      stepExecutionId,
    };
    return tx === undefined
      ? inTx((t) => claimMatchingEcho(t, params))
      : claimMatchingEcho(tx, params);
  }

  async function claimedBy(mid: string): Promise<string | null> {
    const row = await tdb.sql
      .selectFrom('outbound_echoes')
      .select('claimed_by_step_execution_id')
      .where('mid', '=', mid)
      .executeTakeFirstOrThrow();
    return row.claimed_by_step_execution_id;
  }

  it('claims the oldest unclaimed match and sets claimed_by_step_execution_id', async () => {
    const newer = await echo({ sentAt: at(2 * SECOND_MS) });
    const oldest = await echo({ sentAt: at(SECOND_MS) });
    const step = randomUUID();

    expect(await claim(step)).toEqual({ mid: oldest });
    expect(await claimedBy(oldest)).toBe(step);
    expect(await claimedBy(newer)).toBeNull();
  });

  it('a second reconcile skips the claimed echo and takes the next match', async () => {
    const oldest = await echo({ sentAt: at(SECOND_MS) });
    const newer = await echo({ sentAt: at(2 * SECOND_MS) });
    const first = randomUUID();
    const second = randomUUID();

    await claim(first);

    expect(await claim(second)).toEqual({ mid: newer });
    expect(await claimedBy(oldest)).toBe(first);
    expect(await claimedBy(newer)).toBe(second);
  });

  it('an echo sent exactly at sentAtFrom counts, so one that arrived before the job ran matches', async () => {
    const mid = await echo({ sentAt: SENT_AT_FROM });

    expect(await claim(randomUUID())).toEqual({ mid });
  });

  it.each<[string, EchoOver]>([
    ['another recipient', { recipientIgsid: OTHER_SENDER }],
    ['a different text hash', { textHash: OTHER_HASH }],
    ['another account', { accountId: OTHER_ACCT }],
    ['sent_at before sentAtFrom', { sentAt: at(-5 * SECOND_MS - 1) }],
  ])('an echo with %s is not claimed', async (_, over) => {
    const mid = await echo(over);

    expect(await claim(randomUUID())).toBeNull();
    expect(await claimedBy(mid)).toBeNull();
  });

  it('an echo already claimed by another step is not claimed again', async () => {
    const mid = await echo();
    const owner = randomUUID();
    await claim(owner);

    expect(await claim(randomUUID())).toBeNull();
    expect(await claimedBy(mid)).toBe(owner);
  });

  it(`${ADR_0005_OTHER_LEAD}: only the other lead's echo exists, so nothing is claimed`, async () => {
    const otherLead = await echo({ recipientIgsid: OTHER_SENDER, sentAt: at(SECOND_MS) });

    expect(await claim(randomUUID())).toBeNull();
    expect(await claimedBy(otherLead)).toBeNull();
  });

  // Polls until p settles or a backend of this database waits on an ungranted lock; ~5 s cap.
  async function settledOrLockWait(p: Promise<unknown>): Promise<void> {
    let settled = false;
    p.then(
      () => (settled = true),
      () => (settled = true),
    );
    for (let i = 0; i < 500; i++) {
      if (settled) return;
      const { rows } = await sql<{ n: number }>`
        SELECT count(*)::int AS n FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
        WHERE NOT l.granted AND a.datname = current_database()
      `.execute(tdb.sql);
      if ((rows[0]?.n ?? 0) > 0) return;
      await sleep(10);
    }
    throw new Error('the second reconcile neither finished nor waited on a lock after 500 polls');
  }

  it('two reconciles racing for one echo in concurrent transactions: exactly one claims it', async () => {
    const mid = await echo();
    const stepA = randomUUID();
    const stepB = randomUUID();
    const aClaimed = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();

    const a = withTx(tdb.db, async (tx) => {
      const r = await claim(stepA, tx);
      aClaimed.resolve();
      await release.promise;
      return r;
    });
    await Promise.race([aClaimed.promise, a]);
    // A holds its claim uncommitted while B runs.
    const b = withTx(tdb.db, (tx) => claim(stepB, tx));
    try {
      await settledOrLockWait(b);
    } finally {
      release.resolve();
      // Settles b even when the poll threw, so no rejection goes unhandled.
      await Promise.allSettled([a, b]);
    }

    // A claimed before B started, so A wins whether B skips the locked row or waits for it.
    expect([await a, await b]).toEqual([{ mid }, null]);
    expect(await claimedBy(mid)).toBe(stepA);
  });
});
