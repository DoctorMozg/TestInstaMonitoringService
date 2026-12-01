import { randomUUID } from 'node:crypto';
import { sql, type Insertable, type Selectable } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { sqlOf, withTx, type Tx } from './connection.ts';
import {
  deleteOldEchoes,
  deleteOldInboxEvents,
  redactRunContexts,
  redactUnmatched,
} from './retention.ts';
import type { InboxEvents, Runs } from './types.ts';

const ADR_0001_INBOX_SWEEP =
  'ADR-0001: "`retention_sweep` deletes in batches of 1000 rows per statement" ... "`inbox_events` older than 30 days, except `routing_outcome = \'unmatched\'` rows (leads)"';
const ADR_0008_ROW_5_REDACT =
  'ADR-0008 row 5: "Redacting an `unmatched` row replaces the whole `payload` with `{"text": "[redacted]"}` and sets `redacted_at`; kind, ids, times and `sender_id` stay in their columns"';
const ADR_0008_ROW_3 =
  'ADR-0008 row 3: "redaction counts from `ended_at`, sets `context_redacted_at`, skips active runs and is idempotent"';
const ADR_0001_ECHOES =
  'ADR-0001: "It removes ... `outbound_echoes` older than 7 days" in batches per statement';

const CUTOFF = new Date('2026-06-01T00:00:00.000Z');
const NOW = new Date('2026-08-30T00:00:00.000Z');
const LATER = new Date('2026-08-31T00:00:00.000Z');
const MINUTE_MS = 60_000;
const DAY_MS = 86_400_000;
const ACCT = 'acct-1';
const AUTOMATION = randomUUID();
const VERSION = randomUUID();
const REDACTED_PAYLOAD = { text: '[redacted]' };

function at(ms: number): Date {
  return new Date(CUTOFF.getTime() + ms);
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

async function seedEvent(over: Partial<Insertable<InboxEvents>> = {}): Promise<string> {
  const id = randomUUID();
  await tdb.sql
    .insertInto('inbox_events')
    .values({
      id,
      platform: 'instagram',
      account_id: ACCT,
      event_kind: 'message',
      external_id: randomUUID(),
      event_at: at(-DAY_MS),
      received_at: at(-DAY_MS),
      sender_id: 'igsid-1',
      payload: { text: 'my email is a@b.c' },
      routing_outcome: 'no_match',
      routed_at: at(-DAY_MS),
      redacted_at: null,
      decode_error: null,
      ...over,
    })
    .execute();
  return id;
}

async function eventRow(id: string): Promise<Selectable<InboxEvents> | undefined> {
  return tdb.sql.selectFrom('inbox_events').selectAll().where('id', '=', id).executeTakeFirst();
}

async function remainingEventIds(): Promise<string[]> {
  const rows = await tdb.sql.selectFrom('inbox_events').select('id').execute();
  return rows.map((r) => r.id).sort();
}

// Calls fn until it returns 0, collecting each pass's count; gives up after 20 passes.
async function drain(fn: () => Promise<number>): Promise<number[]> {
  const counts: number[] = [];
  for (let i = 0; i < 20; i++) {
    const n = await fn();
    counts.push(n);
    if (n === 0) return counts;
  }
  throw new Error(`no empty pass after 20 calls: ${counts.join(',')}`);
}

// Hold a concurrent update until the retention statement is actually waiting on its row.
async function sweepAfterConcurrentUpdate(
  id: string,
  outcome: 'unmatched' | 'no_match',
  sweep: (tx: Tx) => Promise<number>,
): Promise<number> {
  const client = await tdb.pool.connect();
  let resolvePid: (pid: number) => void = () => {};
  const pidReady = new Promise<number>((resolve) => {
    resolvePid = resolve;
  });
  let finished = false;
  let pending: Promise<number> | undefined;
  try {
    await client.query('BEGIN');
    await client.query('UPDATE inbox_events SET routing_outcome = $1 WHERE id = $2', [outcome, id]);
    pending = inTx(async (tx) => {
      const result = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
      const pid = result.rows[0]?.pid;
      if (pid === undefined) throw new Error('backend PID missing');
      resolvePid(pid);
      return sweep(tx);
    }).finally(() => {
      finished = true;
    });
    const pid = await Promise.race([
      pidReady,
      pending.then(() => {
        throw new Error('retention finished before reporting its backend');
      }),
    ]);
    const deadline = AbortSignal.timeout(5000);
    for (;;) {
      if (finished) throw new Error('retention completed before waiting on the row');
      const result = await sql<{ pids: number[] }>`SELECT pg_blocking_pids(${pid}) AS pids`.execute(
        tdb.sql,
      );
      if ((result.rows[0]?.pids.length ?? 0) > 0) break;
      if (deadline.aborted) throw new Error('retention did not wait on the row');
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    await client.query('COMMIT');
    return await pending;
  } finally {
    await client.query('ROLLBACK');
    client.release();
    if (pending !== undefined) await pending;
  }
}

describe('retention eligibility after a concurrent update', () => {
  it('preserves a lead that becomes unmatched while deletion waits', async () => {
    const id = await seedEvent({ routing_outcome: 'no_match' });
    const count = await sweepAfterConcurrentUpdate(id, 'unmatched', (tx) =>
      deleteOldInboxEvents(tx, { before: CUTOFF, limit: 1 }),
    );
    expect(count).toBe(0);
    expect(await eventRow(id)).toMatchObject({ routing_outcome: 'unmatched' });
  });

  it('does not redact a lead that becomes matched while redaction waits', async () => {
    const id = await seedEvent({ routing_outcome: 'unmatched' });
    const count = await sweepAfterConcurrentUpdate(id, 'no_match', (tx) =>
      redactUnmatched(tx, { before: CUTOFF, limit: 1, now: NOW }),
    );
    expect(count).toBe(0);
    expect(await eventRow(id)).toMatchObject({
      routing_outcome: 'no_match',
      redacted_at: null,
      payload: { text: 'my email is a@b.c' },
    });
  });
});

describe(`${ADR_0001_INBOX_SWEEP}`, () => {
  function sweep(limit: number): Promise<number> {
    return inTx((tx) => deleteOldInboxEvents(tx, { before: CUTOFF, limit }));
  }

  it('a delete pass removes at most `limit` rows per call and repeated calls drain the backlog', async () => {
    for (let i = 0; i < 5; i++) await seedEvent();

    expect(await sweep(2)).toBe(2);
    expect(await remainingEventIds()).toHaveLength(3);
    expect(await drain(() => sweep(2))).toEqual([2, 1, 0]);
    expect(await remainingEventIds()).toEqual([]);
  });

  it('deletes rows received before the cutoff whatever routed_at says', async () => {
    await seedEvent({ routing_outcome: null, routed_at: null });
    await seedEvent({ routing_outcome: 'started', routed_at: at(-MINUTE_MS) });
    // Routed after the cutoff still counts from received_at.
    await seedEvent({ routing_outcome: 'answered', routed_at: at(10 * DAY_MS) });

    expect(await sweep(100)).toBe(3);
    expect(await remainingEventIds()).toEqual([]);
  });

  it('keeps rows received at or after the cutoff', async () => {
    const atCutoff = await seedEvent({ received_at: CUTOFF });
    const after = await seedEvent({ received_at: at(MINUTE_MS) });
    await seedEvent({ received_at: at(-1) });

    expect(await sweep(100)).toBe(1);
    expect(await remainingEventIds()).toEqual([atCutoff, after].sort());
  });

  it('`unmatched` rows are never deleted by deleteOldInboxEvents', async () => {
    const lead = await seedEvent({ routing_outcome: 'unmatched', received_at: at(-200 * DAY_MS) });
    const redactedLead = await seedEvent({
      routing_outcome: 'unmatched',
      received_at: at(-200 * DAY_MS),
      payload: REDACTED_PAYLOAD,
      redacted_at: at(-100 * DAY_MS),
    });
    await seedEvent({ routing_outcome: 'no_match' });

    expect(await drain(() => sweep(1))).toEqual([1, 0]);
    expect(await remainingEventIds()).toEqual([lead, redactedLead].sort());
  });

  it('an empty table deletes 0 rows', async () => {
    expect(await sweep(10)).toBe(0);
  });
});

describe(`${ADR_0008_ROW_5_REDACT}`, () => {
  function redact(limit: number, now: Date = NOW): Promise<number> {
    return inTx((tx) => redactUnmatched(tx, { before: CUTOFF, limit, now }));
  }

  it('replaces the whole payload, sets redacted_at = now and keeps every other column', async () => {
    const id = await seedEvent({
      routing_outcome: 'unmatched',
      event_kind: 'message',
      external_id: 'mid-42',
      event_at: at(-3 * DAY_MS),
      received_at: at(-2 * DAY_MS),
      sender_id: 'igsid-9',
      routed_at: at(-2 * DAY_MS + MINUTE_MS),
      payload: { text: 'a@b.c', attachments: [{ type: 'image', url: 'https://x' }] },
    });
    const before = await eventRow(id);
    if (before === undefined) throw new Error('seeded row missing');

    expect(await redact(10)).toBe(1);

    expect(await eventRow(id)).toEqual({
      ...before,
      payload: REDACTED_PAYLOAD,
      redacted_at: NOW,
    });
  });

  it('touches only `unmatched` rows received before the cutoff', async () => {
    const recentLead = await seedEvent({ routing_outcome: 'unmatched', received_at: CUTOFF });
    const oldNoMatch = await seedEvent({ routing_outcome: 'no_match' });
    const oldUnrouted = await seedEvent({ routing_outcome: null, routed_at: null });
    const oldLead = await seedEvent({ routing_outcome: 'unmatched' });

    expect(await redact(10)).toBe(1);

    expect(await eventRow(oldLead)).toMatchObject({ payload: REDACTED_PAYLOAD, redacted_at: NOW });
    for (const id of [recentLead, oldNoMatch, oldUnrouted]) {
      expect(await eventRow(id)).toMatchObject({
        payload: { text: 'my email is a@b.c' },
        redacted_at: null,
      });
    }
  });

  it('a pass redacts at most `limit` rows and repeated passes drain the backlog', async () => {
    for (let i = 0; i < 3; i++) await seedEvent({ routing_outcome: 'unmatched' });

    expect(await drain(() => redact(2))).toEqual([2, 1, 0]);

    const rows = await tdb.sql
      .selectFrom('inbox_events')
      .select(['payload', 'redacted_at'])
      .execute();
    expect(rows).toEqual(
      Array.from({ length: 3 }, () => ({ payload: REDACTED_PAYLOAD, redacted_at: NOW })),
    );
  });

  it('an already-redacted row is not touched again: the second pass returns 0', async () => {
    const id = await seedEvent({ routing_outcome: 'unmatched' });
    await redact(10, NOW);

    expect(await redact(10, LATER)).toBe(0);
    expect(await eventRow(id)).toMatchObject({ redacted_at: NOW });
  });
});

describe(`${ADR_0008_ROW_3}`, () => {
  beforeEach(async () => {
    // The automation goes in before its version; the deferred FK allows that order.
    await tdb.sql.transaction().execute(async (trx) => {
      await trx
        .insertInto('automations')
        .values({
          id: AUTOMATION,
          account_id: ACCT,
          name: 'a',
          current_version_id: VERSION,
          created_at: at(-400 * DAY_MS),
        })
        .execute();
      await trx
        .insertInto('automation_versions')
        .values({
          id: VERSION,
          automation_id: AUTOMATION,
          version: 1,
          definition: {},
          created_at: at(-400 * DAY_MS),
        })
        .execute();
    });
  });

  type RunOver = Pick<Insertable<Runs>, 'status' | 'end_reason' | 'ended_at'> &
    Partial<Pick<Insertable<Runs>, 'context' | 'context_redacted_at'>>;

  const ENDED_OLD: RunOver = { status: 'ended', end_reason: 'completed', ended_at: at(-DAY_MS) };
  const ACTIVE: RunOver = { status: 'active', end_reason: null, ended_at: null };

  async function seedRun(over: RunOver): Promise<string> {
    const id = randomUUID();
    await tdb.sql
      .insertInto('runs')
      .values({
        id,
        automation_id: AUTOMATION,
        automation_version_id: VERSION,
        platform: 'instagram',
        account_id: ACCT,
        trigger_comment_id: 'c1',
        trigger_parent_comment_id: null,
        post_id: 'p1',
        contact_igsid: 'igsid-1',
        trigger_author_id: 'u1',
        trigger_comment_at: at(-300 * DAY_MS),
        trigger_key: randomUUID(),
        once_key: null,
        cursor: 2,
        cursor_seq: 4,
        version: 4,
        context: { email: 'a@b.c', name: 'Ann' },
        context_redacted_at: null,
        created_at: at(-300 * DAY_MS),
        ...over,
      })
      .execute();
    return id;
  }

  async function runRow(id: string): Promise<Selectable<Runs>> {
    return tdb.sql.selectFrom('runs').selectAll().where('id', '=', id).executeTakeFirstOrThrow();
  }

  function redact(limit: number, now: Date = NOW): Promise<number> {
    return inTx((tx) => redactRunContexts(tx, { endedBefore: CUTOFF, limit, now }));
  }

  it('replaces every collected value with "[redacted]", keeps the keys and sets context_redacted_at = now', async () => {
    const id = await seedRun(ENDED_OLD);
    const before = await runRow(id);

    expect(await redact(10)).toBe(1);

    expect(await runRow(id)).toEqual({
      ...before,
      context: { email: '[redacted]', name: '[redacted]' },
      context_redacted_at: NOW,
    });
  });

  it.each<[string, RunOver]>([
    ['failed', { status: 'failed', end_reason: 'send_failed', ended_at: at(-DAY_MS) }],
    ['cancelled', { status: 'cancelled', end_reason: 'cancelled', ended_at: at(-DAY_MS) }],
  ])('a %s run ended before the cutoff is redacted too', async (_, over) => {
    const id = await seedRun(over);

    expect(await redact(10)).toBe(1);
    expect(await runRow(id)).toMatchObject({
      context: { email: '[redacted]', name: '[redacted]' },
      context_redacted_at: NOW,
    });
  });

  it('an empty context counts as redacted: it stays {}, gets context_redacted_at and later passes skip it', async () => {
    const id = await seedRun({ ...ENDED_OLD, context: {} });

    expect(await redact(10)).toBe(1);
    expect(await runRow(id)).toMatchObject({ context: {}, context_redacted_at: NOW });
    expect(await redact(10, LATER)).toBe(0);
  });

  it('non-string collected values are replaced too, top-level keys only', async () => {
    const id = await seedRun({
      ...ENDED_OLD,
      context: { n: 42, nested: { a: 'x' }, list: ['y'], flag: true, none: null },
    });

    expect(await redact(10)).toBe(1);
    expect((await runRow(id)).context).toEqual({
      n: '[redacted]',
      nested: '[redacted]',
      list: '[redacted]',
      flag: '[redacted]',
      none: '[redacted]',
    });
  });

  it('active runs are never redacted, however old', async () => {
    const id = await seedRun(ACTIVE);

    expect(await redact(10)).toBe(0);
    expect(await runRow(id)).toMatchObject({
      context: { email: 'a@b.c', name: 'Ann' },
      context_redacted_at: null,
    });
  });

  it('runs ended at or after the cutoff are left alone', async () => {
    const atCutoff = await seedRun({ ...ENDED_OLD, ended_at: CUTOFF });
    const after = await seedRun({ ...ENDED_OLD, ended_at: at(MINUTE_MS) });

    expect(await redact(10)).toBe(0);
    for (const id of [atCutoff, after]) {
      expect(await runRow(id)).toMatchObject({
        context: { email: 'a@b.c', name: 'Ann' },
        context_redacted_at: null,
      });
    }
  });

  it('a pass redacts at most `limit` runs and repeated passes drain the backlog', async () => {
    for (let i = 0; i < 3; i++) await seedRun(ENDED_OLD);

    expect(await drain(() => redact(2))).toEqual([2, 1, 0]);

    const rows = await tdb.sql
      .selectFrom('runs')
      .select(['context', 'context_redacted_at'])
      .execute();
    expect(rows).toEqual(
      Array.from({ length: 3 }, () => ({
        context: { email: '[redacted]', name: '[redacted]' },
        context_redacted_at: NOW,
      })),
    );
  });

  it('a second pass touches 0 rows and keeps the first context_redacted_at', async () => {
    const id = await seedRun(ENDED_OLD);
    await redact(10, NOW);

    expect(await redact(10, LATER)).toBe(0);
    expect(await runRow(id)).toMatchObject({ context_redacted_at: NOW });
  });
});

describe(`${ADR_0001_ECHOES}`, () => {
  async function seedEcho(sentAt: Date): Promise<string> {
    const mid = `m-${randomUUID()}`;
    await tdb.sql
      .insertInto('outbound_echoes')
      .values({
        id: randomUUID(),
        mid,
        account_id: ACCT,
        recipient_igsid: 'igsid-1',
        text_hash: 'sha256:aaa',
        sent_at: sentAt,
        claimed_by_step_execution_id: null,
      })
      .execute();
    return mid;
  }

  function sweep(limit: number): Promise<number> {
    return inTx((tx) => deleteOldEchoes(tx, { before: CUTOFF, limit }));
  }

  it('echoes older than the cutoff are deleted in batches of at most `limit`, newer ones kept', async () => {
    for (let i = 0; i < 3; i++) await seedEcho(at(-(i + 1) * MINUTE_MS));
    const atCutoff = await seedEcho(CUTOFF);
    const newer = await seedEcho(at(MINUTE_MS));

    expect(await drain(() => sweep(2))).toEqual([2, 1, 0]);

    const rows = await tdb.sql.selectFrom('outbound_echoes').select('mid').execute();
    expect(rows.map((r) => r.mid).sort()).toEqual([atCutoff, newer].sort());
  });

  it('a claimed echo older than the cutoff is deleted as well', async () => {
    const mid = await seedEcho(at(-MINUTE_MS));
    await tdb.sql
      .updateTable('outbound_echoes')
      .set({ claimed_by_step_execution_id: randomUUID() })
      .where('mid', '=', mid)
      .execute();

    expect(await sweep(10)).toBe(1);
  });
});
