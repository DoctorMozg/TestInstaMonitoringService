import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { createDb, destroyDb, pgErrorCode, sqlOf, withTx, type Db, type Tx } from '#db/connection';
import type { EventKind, Platform } from '#db/enums';
import { ingest, type IngestEvent } from './ingest.ts';
import { KIND_SPECS, inboxKey } from './kinds.ts';

const ADR_0001_INGEST =
  'ADR-0001: "`ingest` writes the inbox row and the `process_inbox` job in one statement; a duplicate platform event id enqueues nothing new"';
const ADR_0008_ROW_16 =
  'ADR-0008 row 16: "every event row and its `process_inbox` enqueue in one multi-row CTE statement"';
const ADR_0008_ROW_16_FALLBACK =
  'ADR-0008 row 16: "`account_id` is null when `entry.id` is unreadable"';
const U35 =
  'Design premise U35: "concurrent ingest statements do not insert overlapping `(platform, external_id)` keys in opposite order"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:01:00.000Z');
const T2 = new Date('2026-01-01T00:02:00.000Z');
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
// Kysely's BEGIN/COMMIT/ROLLBACK and SET statements never match, so only data statements count.
const DATA_SQL = /\b(?:inbox_events|jobs)\b/i;
// The rows travel as one jsonb parameter plus the kind spec's three ints, whatever the batch size.
const MAX_INGEST_PARAMS = 4;
const U35_REPETITIONS = 20;
const U35_BATCH = 600;
// Batch B starts this many keys later, so U35_BATCH - U35_OFFSET keys are shared.
const U35_OFFSET = 200;
const U35_TOTAL = U35_OFFSET + U35_BATCH;

type QueryFn = (...args: unknown[]) => unknown;

type Statement = { sql: string; params: number };

type Observed<T> =
  | { ok: true; value: T; statements: Statement[] }
  | { ok: false; error: unknown; statements: Statement[] };

let tdb: TestDatabase;
let counting: Db;
const log: Statement[] = [];

beforeAll(async () => {
  tdb = await startTestDatabase();
  counting = countingDb(tdb.url, log);
});

afterAll(async () => {
  // Either handle is unassigned when beforeAll failed.
  try {
    if ((counting as Db | undefined) !== undefined) await destroyDb(counting);
  } finally {
    await (tdb as TestDatabase | undefined)?.stop();
  }
});

beforeEach(async () => {
  await tdb.reset();
});

function pad4(i: number): string {
  return String(i).padStart(4, '0');
}

function range(from: number, to: number): number[] {
  return Array.from({ length: to - from }, (_, k) => from + k);
}

function event(externalId: string, over: Partial<IngestEvent> = {}): IngestEvent {
  return {
    id: randomUUID(),
    jobId: randomUUID(),
    platform: 'instagram',
    accountId: ACCT_A,
    eventKind: 'comment',
    externalId,
    eventAt: T0,
    receivedAt: T1,
    senderId: 'u-1',
    payload: { text: 'hello' },
    decodeError: null,
    ...over,
  };
}

// Kysely checks a client out with pool.connect() and calls client.query, never pool.query.
function countingDb(url: string, sink: Statement[]): Db {
  const pool = new pg.Pool({ connectionString: url });
  pool.on('connect', (client) => {
    const original = (client.query as unknown as QueryFn).bind(client);
    const wrapped: QueryFn = (...args) => {
      const [first, second] = args;
      const params = Array.isArray(second) ? second.length : 0;
      if (typeof first === 'string') sink.push({ sql: first, params });
      else if (typeof first === 'object' && first !== null && 'text' in first) {
        sink.push({ sql: String(first.text), params });
      }
      return original(...args);
    };
    (client as unknown as { query: QueryFn }).query = wrapped;
  });
  return createDb(pool);
}

async function observe<T>(fn: (tx: Tx) => Promise<T>): Promise<Observed<T>> {
  let observed = undefined as Observed<T> | undefined;
  try {
    await withTx(counting, async (tx) => {
      log.length = 0;
      try {
        const value = await fn(tx);
        observed = { ok: true, value, statements: log.filter((s) => DATA_SQL.test(s.sql)) };
      } catch (error) {
        // Copy before rethrowing: the rethrow makes Kysely send ROLLBACK through the same client.
        observed = { ok: false, error, statements: log.filter((s) => DATA_SQL.test(s.sql)) };
        throw error;
      }
    });
  } catch (error) {
    if (observed?.ok !== false || observed.error !== error) throw error;
  }
  if (observed === undefined) throw new Error('observe: fn neither resolved nor rejected');
  return observed;
}

async function statementsOf<T>(
  fn: (tx: Tx) => Promise<T>,
): Promise<{ result: T; statements: Statement[] }> {
  const o = await observe(fn);
  if (!o.ok) throw o.error;
  return { result: o.value, statements: o.statements };
}

async function rejectionOf(
  fn: (tx: Tx) => Promise<unknown>,
): Promise<{ error: unknown; statements: Statement[] }> {
  const o = await observe(fn);
  if (o.ok) throw new Error(`expected a rejection, got ${JSON.stringify(o.value)}`);
  return { error: o.error, statements: o.statements };
}

function barrier(n: number): { arrive(): Promise<void>; fail(reason: unknown): void } {
  const gate = Promise.withResolvers<void>();
  // Waiters see a rejection through arrive(); this only keeps an unawaited gate from counting as unhandled.
  gate.promise.catch(() => undefined);
  let arrived = 0;
  return {
    arrive() {
      arrived += 1;
      if (arrived === n) gate.resolve();
      return gate.promise;
    },
    // A side that fails before arriving releases the other instead of leaving it waiting for the test timeout.
    fail(reason) {
      gate.reject(reason);
    },
  };
}

function describeFailure(err: unknown): string {
  return pgErrorCode(err) ?? (err instanceof Error ? err.message : String(err));
}

function messageOf(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

async function inboxRows() {
  return tdb.sql.selectFrom('inbox_events').selectAll().orderBy('external_id').execute();
}

async function jobRows() {
  return tdb.sql.selectFrom('jobs').selectAll().orderBy('dedupe_key').execute();
}

async function jobByKey(dedupeKey: string) {
  return tdb.sql
    .selectFrom('jobs')
    .selectAll()
    .where('dedupe_key', '=', dedupeKey)
    .executeTakeFirstOrThrow();
}

async function inboxById(id: string) {
  return tdb.sql
    .selectFrom('inbox_events')
    .selectAll()
    .where('id', '=', id)
    .executeTakeFirstOrThrow();
}

async function expectNothingWritten(): Promise<void> {
  expect(await inboxRows()).toHaveLength(0);
  expect(await jobRows()).toHaveLength(0);
}

describe(`${ADR_0001_INGEST}`, () => {
  it('one statement writes the inbox rows and their jobs', async () => {
    const batch = ['ext-1', 'ext-2', 'ext-3'].map((x) => event(x));

    const { result, statements } = await statementsOf((tx) => ingest(tx, batch));

    expect(result).toEqual({ inserted: 3 });
    expect(statements).toHaveLength(1);
    expect(statements[0]?.sql).toMatch(/\binbox_events\b/i);
    expect(statements[0]?.sql).toMatch(/\bjobs\b/i);
    expect(statements[0]?.params).toBeLessThanOrEqual(MAX_INGEST_PARAMS);
    expect(await inboxRows()).toHaveLength(3);
    expect(await jobRows()).toHaveLength(3);
  });

  it('a duplicate platform event id enqueues nothing new', async () => {
    const first = ['ext-1', 'ext-2', 'ext-3'].map((x) => event(x));
    await withTx(tdb.db, (tx) => ingest(tx, first));
    const second = ['ext-1', 'ext-2', 'ext-3'].map((x) => event(x));

    const { result, statements } = await statementsOf((tx) => ingest(tx, second));

    expect(result).toEqual({ inserted: 0 });
    expect(statements).toHaveLength(1);
    expect((await inboxRows()).map((r) => r.id)).toEqual(first.map((e) => e.id));
    const jobs = await jobRows();
    expect(jobs.map((j) => j.id).toSorted()).toEqual(first.map((e) => e.jobId).toSorted());
    const keys = jobs.map((j) => j.dedupe_key);
    for (const e of second) expect(keys).not.toContain(inboxKey(e.id));
  });

  it('a partial duplicate batch enqueues only the new events', async () => {
    const original = event('ext-1');
    await withTx(tdb.db, (tx) => ingest(tx, [original]));
    const e2 = event('ext-2');
    const e3 = event('ext-3');

    const result = await withTx(tdb.db, (tx) => ingest(tx, [event('ext-1'), e2, e3]));

    expect(result).toEqual({ inserted: 2 });
    expect((await inboxRows()).map((r) => r.id)).toEqual([original.id, e2.id, e3.id]);
    const jobs = await jobRows();
    expect(jobs.map((j) => j.id).toSorted()).toEqual(
      [original.jobId, e2.jobId, e3.jobId].toSorted(),
    );
    const keys = jobs.map((j) => j.dedupe_key);
    expect(keys).toHaveLength(3);
    expect(keys).toEqual(
      expect.arrayContaining([original.id, e2.id, e3.id].map((id) => inboxKey(id))),
    );
  });

  it('an in-batch duplicate key stores the first event in input order', async () => {
    const a = event('ext-9');
    const b = event('ext-9');

    const result = await withTx(tdb.db, (tx) => ingest(tx, [a, b]));

    expect(result).toEqual({ inserted: 1 });
    expect((await inboxRows()).map((r) => r.id)).toEqual([a.id]);
    const jobs = await jobRows();
    expect(jobs.map((j) => [j.id, j.dedupe_key])).toEqual([[a.jobId, inboxKey(a.id)]]);
  });
});

describe(`${ADR_0008_ROW_16}`, () => {
  it('stores every inbox column and a process_inbox job built from KIND_SPECS', async () => {
    const e = event('ext-1', {
      platform: 'instagram',
      accountId: ACCT_B,
      eventKind: 'message',
      eventAt: T0,
      receivedAt: T1,
      senderId: 'u-7',
      payload: { text: 'hello', n: 1 },
      decodeError: null,
    });

    const result = await withTx(tdb.db, (tx) => ingest(tx, [e]));

    expect(result).toEqual({ inserted: 1 });
    expect(await inboxRows()).toEqual([
      {
        id: e.id,
        platform: 'instagram',
        account_id: ACCT_B,
        event_kind: 'message',
        external_id: 'ext-1',
        event_at: T0,
        received_at: T1,
        sender_id: 'u-7',
        payload: { text: 'hello', n: 1 },
        decode_error: null,
        routing_outcome: null,
        routed_at: null,
        redacted_at: null,
      },
    ]);
    expect(KIND_SPECS.process_inbox).toMatchObject({
      priority: 0,
      maxAttempts: 10,
      currentPayloadV: 1,
    });
    const jobs = await jobRows();
    expect(jobs).toEqual([
      {
        id: e.jobId,
        kind: 'process_inbox',
        payload: { envelope: { accountId: ACCT_B }, body: { inboxEventId: e.id } },
        payload_v: KIND_SPECS.process_inbox.currentPayloadV,
        account_id: ACCT_B,
        first_released_at: null,
        priority: KIND_SPECS.process_inbox.priority,
        run_at: T1,
        attempts: 0,
        attempt_started: false,
        max_attempts: KIND_SPECS.process_inbox.maxAttempts,
        status: 'queued',
        lease_token: null,
        lease_until: null,
        dedupe_key: inboxKey(e.id),
        last_error: null,
        created_at: T1,
        finished_at: null,
      },
    ]);
    expect(jobs[0]?.dedupe_key).toBe(`inbox:${e.id}`);
  });

  it('pairs each event of an unsorted mixed batch with its own row and job', async () => {
    // Input order is not key order, so a job joined to the wrong source row shows up as a mismatch.
    const cases = [
      {
        e: event('ext-c', {
          accountId: ACCT_B,
          eventKind: 'message',
          receivedAt: T2,
          senderId: 'u-c',
          decodeError: null,
        }),
        envelope: { accountId: ACCT_B },
      },
      {
        e: event('ext-a', {
          accountId: null,
          eventKind: 'other',
          receivedAt: T0,
          senderId: null,
          decodeError: 'bad item',
        }),
        envelope: {},
      },
      {
        e: event('ext-b', {
          accountId: ACCT_A,
          eventKind: 'comment',
          receivedAt: T1,
          senderId: 'u-b',
          decodeError: 'truncated',
        }),
        envelope: { accountId: ACCT_A },
      },
    ];

    const result = await withTx(tdb.db, (tx) =>
      ingest(
        tx,
        cases.map((c) => c.e),
      ),
    );

    expect(result).toEqual({ inserted: 3 });
    for (const { e, envelope } of cases) {
      expect(await inboxById(e.id)).toMatchObject({
        external_id: e.externalId,
        account_id: e.accountId,
        event_kind: e.eventKind,
        received_at: e.receivedAt,
        decode_error: e.decodeError,
        sender_id: e.senderId,
      });
      const job = await jobByKey(inboxKey(e.id));
      expect(job).toMatchObject({
        id: e.jobId,
        account_id: e.accountId,
        run_at: e.receivedAt,
        created_at: e.receivedAt,
      });
      expect(job.payload).toStrictEqual({ envelope, body: { inboxEventId: e.id } });
    }
  });

  it('writes through the caller transaction and rolls back with it', async () => {
    const rollback = new Error('caller rolls back');
    let seen: number[] = [];

    await expect(
      withTx(tdb.db, async (tx) => {
        await ingest(tx, [event('ext-1')]);
        const db = sqlOf(tx);
        seen = [
          (await db.selectFrom('inbox_events').select('id').execute()).length,
          (await db.selectFrom('jobs').select('id').execute()).length,
        ];
        throw rollback;
      }),
    ).rejects.toBe(rollback);

    expect(seen).toEqual([1, 1]);
    await expectNothingWritten();
  });

  it('empty input sends no statement', async () => {
    const { result, statements } = await statementsOf((tx) => ingest(tx, []));

    expect(result).toEqual({ inserted: 0 });
    expect(statements).toHaveLength(0);
  });

  it('uppercase ids are accepted and stored canonically', async () => {
    const e = event('ext-1', {
      id: randomUUID().toUpperCase(),
      jobId: randomUUID().toUpperCase(),
    });
    const id = e.id.toLowerCase();

    const result = await withTx(tdb.db, (tx) => ingest(tx, [e]));

    expect(result).toEqual({ inserted: 1 });
    expect((await inboxRows()).map((r) => r.id)).toEqual([id]);
    const jobs = await jobRows();
    expect(jobs.map((j) => j.id)).toEqual([e.jobId.toLowerCase()]);
    expect(jobs[0]?.dedupe_key).toBe(inboxKey(id));
    expect(jobs[0]?.payload).toStrictEqual({
      envelope: { accountId: ACCT_A },
      body: { inboxEventId: id },
    });
  });
});

describe(`${ADR_0008_ROW_16_FALLBACK}`, () => {
  it('a null account stores null columns and omits the envelope accountId key', async () => {
    const e = event('ext-1', {
      accountId: null,
      eventKind: 'other',
      decodeError: 'bad item',
      senderId: null,
    });

    await withTx(tdb.db, (tx) => ingest(tx, [e]));

    const inbox = await inboxRows();
    expect(inbox.map((r) => [r.account_id, r.decode_error, r.event_kind, r.sender_id])).toEqual([
      [null, 'bad item', 'other', null],
    ]);
    const jobs = await jobRows();
    expect(jobs).toHaveLength(1);
    expect(jobs[0]?.account_id).toBeNull();
    expect(jobs[0]?.payload).toStrictEqual({ envelope: {}, body: { inboxEventId: e.id } });
  });
});

describe(`${U35}`, () => {
  const key = (r: number, i: number): string => `r${String(r)}-k${pad4(i)}`;

  it(`overlapping batches in opposite order both commit, ${String(U35_REPETITIONS)} repetitions`, async () => {
    for (let r = 0; r < U35_REPETITIONS; r++) {
      // A takes the shared keys ascending and B descending: a lock cycle without a fixed order.
      const a = range(0, U35_BATCH).map((i) => event(key(r, i)));
      const b = range(U35_OFFSET, U35_TOTAL)
        .toReversed()
        .map((i) => event(key(r, i)));
      const gate = barrier(2);
      const run = (batch: IngestEvent[]) =>
        withTx(tdb.db, async (tx) => {
          await gate.arrive();
          return ingest(tx, batch);
        }).catch((error: unknown) => {
          gate.fail(error);
          throw error;
        });

      const settled = await Promise.allSettled([run(a), run(b)]);

      const failures = settled.flatMap((s) =>
        s.status === 'rejected' ? [describeFailure(s.reason)] : [],
      );
      expect(failures, `repetition ${String(r)}`).toEqual([]);
      const inserted = settled.reduce(
        (sum, s) => sum + (s.status === 'fulfilled' ? s.value.inserted : 0),
        0,
      );
      expect(inserted, `repetition ${String(r)}`).toBe(U35_TOTAL);
      const inbox = await tdb.sql
        .selectFrom('inbox_events')
        .select(['id'])
        .where('external_id', 'like', `r${String(r)}-k%`)
        .execute();
      expect(inbox).toHaveLength(U35_TOTAL);
      const jobs = await tdb.sql
        .selectFrom('jobs')
        .select(['dedupe_key'])
        .where(
          'dedupe_key',
          'in',
          inbox.map((row) => inboxKey(row.id)),
        )
        .execute();
      expect(jobs).toHaveLength(U35_TOTAL);
    }
  });
});

describe('ingest rejects invalid input before any statement', () => {
  it.each<{ name: string; over: Partial<IngestEvent>; fragment: string }>([
    {
      name: 'invalid receivedAt',
      over: { receivedAt: new Date('invalid') },
      fragment: 'receivedAt',
    },
    { name: 'invalid eventAt', over: { eventAt: new Date('invalid') }, fragment: 'eventAt' },
    {
      name: 'unknown platform',
      over: { platform: 'facebook' as Platform },
      fragment: 'unknown platform "facebook"',
    },
  ])('$name names the field and the event, writes nothing', async ({ over, fragment }) => {
    const bad = event('ext-2', { payload: { text: 'SECRET-PAYLOAD' }, ...over });

    const { error, statements } = await rejectionOf((tx) => ingest(tx, [event('ext-1'), bad]));

    expect(error).toBeInstanceOf(RangeError);
    expect(messageOf(error)).toContain(fragment);
    expect(messageOf(error)).toContain(bad.id);
    expect(messageOf(error)).not.toContain('SECRET-PAYLOAD');
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });

  it.each<{ name: string; payload: unknown }>([
    { name: 'undefined', payload: undefined },
    { name: 'null', payload: null },
  ])('payload $name is a TypeError naming the event', async ({ payload }) => {
    const bad = event('ext-2', { payload });

    const { error, statements } = await rejectionOf((tx) => ingest(tx, [event('ext-1'), bad]));

    expect(error).toBeInstanceOf(TypeError);
    expect(messageOf(error)).toContain('payload');
    expect(messageOf(error)).toContain(bad.id);
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });

  it('an unknown eventKind is a RangeError', async () => {
    const bad = event('ext-1', { eventKind: 'reaction' as EventKind });

    const { error, statements } = await rejectionOf((tx) => ingest(tx, [bad]));

    expect(error).toBeInstanceOf(RangeError);
    expect(messageOf(error)).toContain('unknown eventKind "reaction"');
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });

  it.each<{ name: string; build: () => { events: IngestEvent[]; fragments: string[] } }>([
    {
      name: 'a non-UUID id',
      build: () => ({
        events: [event('ext-1', { id: 'not-a-uuid' })],
        fragments: ['invalid id "not-a-uuid"'],
      }),
    },
    {
      name: 'a non-UUID jobId',
      build: () => ({
        events: [event('ext-1', { jobId: 'not-a-uuid' })],
        fragments: ['invalid jobId "not-a-uuid"'],
      }),
    },
    {
      name: 'two events sharing an id',
      build: () => {
        const id = randomUUID();
        return {
          events: [event('ext-1', { id }), event('ext-2', { id })],
          fragments: ['duplicate id', id, 'events[1]'],
        };
      },
    },
    {
      name: 'two events sharing a jobId',
      build: () => {
        const jobId = randomUUID();
        return {
          events: [event('ext-1', { jobId }), event('ext-2', { jobId })],
          fragments: ['duplicate jobId', jobId, 'events[1]'],
        };
      },
    },
    {
      name: 'two ids differing only in case',
      build: () => {
        const id = randomUUID();
        return {
          events: [event('ext-1', { id }), event('ext-2', { id: id.toUpperCase() })],
          fragments: ['duplicate id', 'events[1]'],
        };
      },
    },
  ])('$name is a RangeError', async ({ build }) => {
    const { events, fragments } = build();

    const { error, statements } = await rejectionOf((tx) => ingest(tx, events));

    expect(error).toBeInstanceOf(RangeError);
    for (const fragment of fragments) expect(messageOf(error)).toContain(fragment);
    expect(statements).toHaveLength(0);
    await expectNothingWritten();
  });
});
