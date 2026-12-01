import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { Writable } from 'node:stream';
import Fastify, { type FastifyBaseLogger, type FastifyInstance } from 'fastify';
import { sql } from 'kysely';
import pg from 'pg';
import type { Logger } from 'pino';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import {
  batchWebhook,
  commentWebhook,
  dmWebhook,
  echoWebhook,
  sign,
  type CommentWebhookInput,
  type MetaWebhook,
} from '../../tests/support/webhooks.ts';
import { createLogger } from '#app/logger';
import { createDb, destroyDb, pgErrorCode } from '#db/connection';
import { inboxKey } from '#jobs/kinds';
import { WEBHOOK_ACK_STATUSES, metrics } from '#shared/metrics';
import { decodeWebhook } from './decode.ts';
import { ingestRequest } from './ingest-request.ts';
import { webhookPlugin } from './plugin.ts';

const ADR_0004_TWO_ITEMS =
  'ADR-0004: "A two-item webhook fixture (two `changes[]` or `messaging[]` items) yields two `inbox_events` rows and two `process_inbox` jobs."';
const ADR_0008_ROW_5_ECHO =
  'ADR-0008 row 5: "a read receipt or edit referencing an echoed `mid` does not block that echo\'s row"';
const ADR_0008_ROW_16_FALLBACK =
  'ADR-0008 row 16: "An item that fails decoding does not fail the request: it is written in the same statement as `event_kind = \'other\'` ... the valid items are written normally, and the request acks 2xx."';
const ADR_0008_ROW_16_NUL =
  'ADR-0008 row 16: "Ingest strips `\\u0000` ... from every stored payload and counts each stripped item in `inbox_nul_stripped_total`."';
const ADR_0007_ROW_8 =
  'ADR-0007 row 8: "HMAC-SHA256 of the raw body with the app secret ... A bad or missing signature returns 401 and is logged without the body."';
const ADR_0006_RAW_BODY =
  'ADR-0006: "A route test posts a raw body to the webhook route and reads the exact bytes, while a management route in the same app still parses JSON."';
const ADR_0004_RECEIVER =
  'ADR-0004: "This service is Meta\'s registered webhook receiver for the app\'s comment and messaging fields"';
const ADR_0001_DUPLICATE = 'ADR-0001: "a duplicate platform event id enqueues nothing new"';
const ADR_0004_FAST_FAILURE = 'ADR-0004: "A fast failure is still a 5xx that Meta redelivers"';
const ADR_0004_ALERTS =
  'ADR-0004: "Alerts: webhook-rate drop (200s acked, counted in-process ...), p99 ack latency above 2 s, non-2xx ack rate above 1%, and any 413."';
const ADR_0004_BODY_LIMIT =
  'ADR-0004: "Explicit `bodyLimit` on the webhook route (Fastify\'s default is 1 MiB). A 413 is redelivered"';
const ADR_0004_INGEST_TX =
  'ADR-0004: "the inbox insert plus the `process_inbox` enqueue run as one SQL statement (a CTE, `jobs/ingest`) inside an explicit transaction under `SET LOCAL statement_timeout = \'2s\'`"';
const ADR_0007_ROW_6 =
  'ADR-0007 row 6: "Message text, collected values, access tokens, app secrets and signature headers are redacted by Pino\'s `redact` paths, never logged."';
const DESIGN_G13 = 'design G13: "comments by the account itself carry `from.self_ig_scoped_id`"';

const ROUTE = '/webhooks/instagram';
const APP_SECRET = 'webhook-app-secret-0123456789';
const VERIFY_TOKEN = 'verify-token-0123456789';
const BODY_LIMIT = 16 * 1024;
const STATEMENT_TIMEOUT_MS = 2000;
// Well under the one-second slow-insert trigger, so the timeout always fires first.
const SHORT_STATEMENT_TIMEOUT_MS = 100;
const T0 = new Date('2026-01-02T00:00:00.000Z');
const ACCOUNT = '17841400000000001';
const TIME_SEC = 1767225000;
const TIME_MS = TIME_SEC * 1000;
// Unreachable on purpose: port 1 refuses connections, so the pool fails fast at checkout.
const UNREACHABLE_URL = 'postgresql://webhook:unused@127.0.0.1:1/none';

type LogLine = Record<string, unknown>;
type Harness = { app: FastifyInstance; raw: () => string; lines: () => LogLine[] };
type PluginOptions = Parameters<typeof webhookPlugin>[1];
type AckStatus = (typeof WEBHOOK_ACK_STATUSES)[number];
type Counts = {
  acks: Record<AckStatus, number>;
  ackObservations: number;
  decodeErrors: number;
  nulStripped: number;
};

let tdb: TestDatabase;
const clock = new FakeClock(T0);
let harness: Harness | undefined;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
  clock.set(T0);
  harness = await startApp();
});

afterEach(async () => {
  // Cleared first so a failed beforeEach never closes the previous test's app twice.
  const closing = harness;
  harness = undefined;
  try {
    await closing?.app.close();
  } finally {
    await dropTestTriggers();
  }
});

function current(): Harness {
  if (harness === undefined) throw new Error('no app was started for this test');
  return harness;
}

function isRecord(v: unknown): v is LogLine {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function captureLogs(): { logger: Logger; raw: () => string; lines: () => LogLine[] } {
  const chunks: string[] = [];
  const destination = new Writable({
    write(chunk: Buffer, _encoding, callback: () => void) {
      chunks.push(chunk.toString('utf8'));
      callback();
    },
  });
  const raw = (): string => chunks.join('');
  const lines = (): LogLine[] =>
    raw()
      .split('\n')
      .filter((l) => l !== '')
      .map((l) => {
        const parsed: unknown = JSON.parse(l);
        if (!isRecord(parsed)) throw new Error(`log line is not a JSON object: ${l}`);
        return parsed;
      });
  // Debug level so a leak at any level shows up in the capture.
  return { logger: createLogger({ level: 'debug', destination }), raw, lines };
}

function pluginOptions(logger: Logger, over: Partial<PluginOptions> = {}): PluginOptions {
  return {
    db: tdb.db,
    clock,
    log: logger,
    appSecret: APP_SECRET,
    verifyToken: VERIFY_TOKEN,
    bodyLimit: BODY_LIMIT,
    statementTimeoutMs: STATEMENT_TIMEOUT_MS,
    ...over,
  };
}

// Fastify and the plugin share one captured logger, so request.log and opts.log both land in it.
async function startApp(over: Partial<PluginOptions> = {}): Promise<Harness> {
  const { logger, raw, lines } = captureLogs();
  // Unwidened, the instance type carries pino's Logger and no longer fits FastifyInstance.
  const app = Fastify({ loggerInstance: logger as FastifyBaseLogger });
  try {
    app.post('/json-probe', async (request) => ({
      parsedAsObject: isRecord(request.body) && !Buffer.isBuffer(request.body),
    }));
    await app.register(webhookPlugin, pluginOptions(logger, over));
    await app.ready();
  } catch (err) {
    await app.close();
    throw err;
  }
  return { app, raw, lines };
}

async function withApp(
  over: Partial<PluginOptions>,
  fn: (h: Harness) => Promise<void>,
): Promise<void> {
  const h = await startApp(over);
  try {
    await fn(h);
  } finally {
    await h.app.close();
  }
}

function isWarnOrWorse(line: LogLine): boolean {
  return typeof line['level'] === 'number' && line['level'] >= 40;
}

function warnOrWorse(h: Harness): LogLine[] {
  return h.lines().filter(isWarnOrWorse);
}

function signatureHex(header: string): string {
  return header.slice('sha256='.length);
}

function bytesOf(body: unknown): Buffer {
  return Buffer.from(JSON.stringify(body), 'utf8');
}

function fixtureBytes(name: string): Buffer {
  return readFileSync(new URL(`../../tests/fixtures/webhooks/${name}.json`, import.meta.url));
}

function fixtureEntry(name: string): unknown {
  const parsed: unknown = JSON.parse(fixtureBytes(name).toString('utf8'));
  if (!isRecord(parsed) || !Array.isArray(parsed['entry'])) {
    throw new Error(`fixture ${name} has no entry list`);
  }
  const entry: unknown = parsed['entry'][0];
  if (entry === undefined) throw new Error(`fixture ${name} has an empty entry list`);
  return entry;
}

async function postRaw(
  bytes: Buffer,
  headers: Record<string, string>,
  app: FastifyInstance = current().app,
) {
  return app.inject({
    method: 'POST',
    url: ROUTE,
    headers: { 'content-type': 'application/json', ...headers },
    payload: bytes,
  });
}

async function deliver(bytes: Buffer, app: FastifyInstance = current().app) {
  return postRaw(bytes, { 'x-hub-signature-256': sign(bytes, APP_SECRET) }, app);
}

async function verificationGet(query: Record<string, string>) {
  return current().app.inject({ method: 'GET', url: ROUTE, query });
}

async function counterValue(counter: {
  get(): Promise<{ values: { value: number }[] }>;
}): Promise<number> {
  return (await counter.get()).values[0]?.value ?? 0;
}

function ackRecord(read: (status: AckStatus) => number): Record<AckStatus, number> {
  // fromEntries widens the keys to string; they are exactly WEBHOOK_ACK_STATUSES.
  return Object.fromEntries(WEBHOOK_ACK_STATUSES.map((s) => [s, read(s)])) as Record<
    AckStatus,
    number
  >;
}

async function readCounts(): Promise<Counts> {
  const ackValues = (await metrics.webhookAcksTotal.get()).values;
  const histogram = (await metrics.webhookAckSeconds.get()).values;
  return {
    acks: ackRecord((s) => ackValues.find((v) => v.labels.status === s)?.value ?? 0),
    ackObservations:
      histogram.find((v) => v.metricName === 'webhook_ack_seconds_count')?.value ?? 0,
    decodeErrors: await counterValue(metrics.inboxDecodeErrorsTotal),
    nulStripped: await counterValue(metrics.inboxNulStrippedTotal),
  };
}

// The registry is process-global, so every metric assertion compares against a snapshot.
async function deltaSince(before: Counts): Promise<Counts> {
  const after = await readCounts();
  return {
    acks: ackRecord((s) => after.acks[s] - before.acks[s]),
    ackObservations: after.ackObservations - before.ackObservations,
    decodeErrors: after.decodeErrors - before.decodeErrors,
    nulStripped: after.nulStripped - before.nulStripped,
  };
}

// Counters may move in an onResponse hook after inject resolves: wait for the expected
// increments, then re-read so zero series are checked only once they had their chance to move.
async function settledDelta(before: Counts, landed: (delta: Counts) => void): Promise<Counts> {
  await vi.waitFor(async () => {
    landed(await deltaSince(before));
  });
  return deltaSince(before);
}

async function connectFailure(pool: pg.Pool): Promise<Error> {
  let client: pg.PoolClient;
  try {
    client = await pool.connect();
  } catch (err) {
    if (err instanceof Error) return err;
    throw err;
  }
  client.release();
  throw new Error('the unreachable pool connected');
}

function ackSum(counts: Counts): number {
  return Object.values(counts.acks).reduce((a, b) => a + b, 0);
}

async function inboxRows() {
  return tdb.sql.selectFrom('inbox_events').selectAll().orderBy('external_id').execute();
}

async function jobRows() {
  return tdb.sql.selectFrom('jobs').selectAll().orderBy('dedupe_key').execute();
}

async function expectNothingStored(): Promise<void> {
  expect(await inboxRows()).toHaveLength(0);
  expect(await jobRows()).toHaveLength(0);
}

async function expectOneJobPerRow(): Promise<void> {
  const rows = await inboxRows();
  const jobs = await jobRows();
  expect(jobs).toHaveLength(rows.length);
  expect(jobs.every((j) => j.kind === 'process_inbox')).toBe(true);
  expect(new Set(jobs.map((j) => j.dedupe_key))).toEqual(new Set(rows.map((r) => inboxKey(r.id))));
  for (const row of rows) {
    const job = jobs.find((j) => j.dedupe_key === inboxKey(row.id));
    expect(job?.payload).toMatchObject({ body: { inboxEventId: row.id } });
  }
}

// DETAIL quotes the stored payload and the PL/pgSQL context names the function, standing in for
// a database error whose detail/where would leak payload text into a log.
async function refuseInserts(table: 'inbox_events' | 'jobs'): Promise<void> {
  await sql`
    CREATE OR REPLACE FUNCTION refuse_test_insert() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      RAISE EXCEPTION 'insert refused' USING ERRCODE = 'P0001', DETAIL = NEW.payload::text;
    END
    $$
  `.execute(tdb.sql);
  await sql`
    CREATE TRIGGER refuse_test_insert BEFORE INSERT ON ${sql.table(table)}
    FOR EACH ROW EXECUTE FUNCTION refuse_test_insert()
  `.execute(tdb.sql);
}

async function slowInboxInserts(): Promise<void> {
  await sql`
    CREATE OR REPLACE FUNCTION slow_test_insert() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      PERFORM pg_sleep(1);
      RETURN NEW;
    END
    $$
  `.execute(tdb.sql);
  await sql`
    CREATE TRIGGER slow_test_insert BEFORE INSERT ON inbox_events
    FOR EACH ROW EXECUTE FUNCTION slow_test_insert()
  `.execute(tdb.sql);
}

async function dropTestTriggers(): Promise<void> {
  await sql`DROP TRIGGER IF EXISTS refuse_test_insert ON inbox_events`.execute(tdb.sql);
  await sql`DROP TRIGGER IF EXISTS refuse_test_insert ON jobs`.execute(tdb.sql);
  await sql`DROP TRIGGER IF EXISTS slow_test_insert ON inbox_events`.execute(tdb.sql);
  await sql`DROP FUNCTION IF EXISTS refuse_test_insert()`.execute(tdb.sql);
  await sql`DROP FUNCTION IF EXISTS slow_test_insert()`.execute(tdb.sql);
}

function comment(text: string, over: Partial<CommentWebhookInput> = {}): MetaWebhook {
  return commentWebhook({
    accountId: ACCOUNT,
    commentId: '18000000000000101',
    postId: '17900000000000001',
    fromId: '5000000000000101',
    text,
    timeSec: TIME_SEC,
    ...over,
  });
}

function dm(text: string, mid = 'mid-dm-0001'): MetaWebhook {
  return dmWebhook({
    accountId: ACCOUNT,
    senderId: '5000000000000102',
    mid,
    text,
    timestampMs: TIME_MS,
  });
}

function oversizeBody(): Buffer {
  return bytesOf(comment('x'.repeat(BODY_LIMIT)));
}

describe(`${ADR_0004_TWO_ITEMS}`, () => {
  it('the two-item fixture answers 200 with two rows and two process_inbox jobs', async () => {
    const res = await deliver(fixtureBytes('two-items'));

    expect(res.statusCode).toBe(200);
    const rows = await inboxRows();
    expect(rows.map((r) => [r.event_kind, r.external_id])).toEqual([
      ['comment', '18000000000000005'],
      ['comment', '18000000000000006'],
    ]);
    await expectOneJobPerRow();
  });

  it('two messaging[] items in one delivery yield two rows and two jobs', async () => {
    const body = batchWebhook([
      ...dm('first', 'mid-two-1').entry,
      ...echoWebhook({
        accountId: ACCOUNT,
        recipientId: '5000000000000102',
        mid: 'mid-two-2',
        text: 'second',
        timestampMs: TIME_MS + 1000,
      }).entry,
    ]);

    const res = await deliver(bytesOf(body));

    expect(res.statusCode).toBe(200);
    expect((await inboxRows()).map((r) => [r.event_kind, r.external_id])).toEqual([
      ['message', 'mid-two-1'],
      ['echo', 'mid-two-2'],
    ]);
    await expectOneJobPerRow();
  });

  it('stored rows carry the injected clock as received_at', async () => {
    await deliver(bytesOf(comment('pricing')));

    const rows = await inboxRows();
    expect(rows).toHaveLength(1);
    expect(rows[0]?.received_at).toEqual(T0);
    expect(rows[0]?.account_id).toBe(ACCOUNT);
  });
});

describe(`${ADR_0008_ROW_5_ECHO}`, () => {
  it('an echo, a read receipt and an edit in one batch store three rows', async () => {
    const echoMid = 'aWdfZAG1faXRlbToxOkVDSE8wMDE';
    const edit = fixtureEntry('edit');
    if (!isRecord(edit) || !Array.isArray(edit['messaging'])) throw new Error('missing edit');
    const message: unknown = edit['messaging'][0];
    if (!isRecord(message) || !isRecord(message['message_edit'])) throw new Error('missing edit');
    message['message_edit']['mid'] = echoMid;
    const body = batchWebhook([fixtureEntry('echo'), fixtureEntry('read'), edit]);

    const res = await deliver(bytesOf(body));

    expect(res.statusCode).toBe(200);
    const rows = await inboxRows();
    expect(rows.map((r) => r.event_kind).toSorted()).toEqual(['echo', 'message_edit', 'other']);
    expect(rows.find((r) => r.event_kind === 'echo')?.external_id).toBe(echoMid);
    const editRow = rows.find((r) => r.event_kind === 'message_edit');
    expect(editRow?.external_id).not.toBe(echoMid);
    expect(JSON.stringify(editRow?.payload)).toContain(echoMid);
    await expectOneJobPerRow();
  });
});

describe(`${ADR_0008_ROW_16_FALLBACK}`, () => {
  it('an undecodable item is stored as other with a decode_error beside the routed row', async () => {
    const before = await readCounts();

    const res = await deliver(fixtureBytes('batch-undecodable'));

    expect(res.statusCode).toBe(200);
    const rows = await inboxRows();
    expect(rows).toHaveLength(2);
    const fallback = rows.find((r) => r.event_kind === 'other');
    expect(fallback?.decode_error).toEqual(expect.any(String));
    expect(fallback?.decode_error).not.toBe('');
    expect(fallback?.event_at).toEqual(T0);
    const routed = rows.find((r) => r.event_kind === 'comment');
    expect(routed?.external_id).toBe('18000000000000007');
    expect(routed?.decode_error).toBeNull();
    await expectOneJobPerRow();
    await settledDelta(before, (d) => {
      expect(d.decodeErrors).toBe(1);
      expect(d.acks['200']).toBe(1);
    });
  });

  it('a malformed entry becomes one fallback row while the other entries still ingest', async () => {
    const malformed = { id: ACCOUNT, time: TIME_SEC, changes: 'not-a-list' };
    const body = batchWebhook([
      ...comment('pricing').entry,
      malformed,
      ...dm('hello', 'mid-mixed-1').entry,
    ]);
    const before = await readCounts();

    const res = await deliver(bytesOf(body));

    expect(res.statusCode).toBe(200);
    const rows = await inboxRows();
    expect(rows.map((r) => r.event_kind).toSorted()).toEqual(['comment', 'message', 'other']);
    const fallback = rows.find((r) => r.event_kind === 'other');
    expect(fallback?.payload).toEqual({ entry: malformed, item: null });
    expect(fallback?.decode_error).toEqual(expect.any(String));
    await expectOneJobPerRow();
    await settledDelta(before, (d) => expect(d.decodeErrors).toBe(1));
  });

  it('a comment time outside the 2000..2100 window becomes a fallback row naming the field', async () => {
    // Milliseconds sent where Meta documents seconds land tens of millennia ahead.
    const late = comment('pricing', { commentId: '18000000000000201', timeSec: TIME_MS });
    const body = batchWebhook([...late.entry, ...dm('hello', 'mid-window-1').entry]);
    const before = await readCounts();

    const res = await deliver(bytesOf(body));

    expect(res.statusCode).toBe(200);
    const rows = await inboxRows();
    expect(rows.map((r) => r.event_kind).toSorted()).toEqual(['message', 'other']);
    const fallback = rows.find((r) => r.event_kind === 'other');
    expect(fallback?.decode_error).toContain('timestamp');
    expect(fallback?.decode_error).toContain('2000..2100');
    expect(fallback?.event_at).toEqual(T0);
    expect(rows.find((r) => r.event_kind === 'message')?.external_id).toBe('mid-window-1');
    await expectOneJobPerRow();
    await settledDelta(before, (d) => {
      expect(d.decodeErrors).toBe(1);
      expect(d.acks['200']).toBe(1);
    });
  });

  it('a delivery whose entries carry zero items answers 200 and stores nothing', async () => {
    for (const body of [
      batchWebhook([]),
      batchWebhook([{ id: ACCOUNT, time: TIME_SEC, changes: [] }]),
    ]) {
      const before = await readCounts();

      const res = await deliver(bytesOf(body));

      expect(res.statusCode).toBe(200);
      await settledDelta(before, (d) => expect(d.acks['200']).toBe(1));
    }
    await expectNothingStored();
  });
});

describe(`${ADR_0008_ROW_16_NUL}`, () => {
  it('a NUL in a DM text is stripped from the stored payload and counted', async () => {
    const before = await readCounts();

    const res = await deliver(bytesOf(dm('pri\u0000cing', 'mid-nul-1')));

    expect(res.statusCode).toBe(200);
    const rows = await inboxRows();
    expect(rows).toHaveLength(1);
    expect(rows[0]?.event_kind).toBe('message');
    expect(rows[0]?.payload).toMatchObject({ item: { message: { text: 'pricing' } } });
    expect(JSON.stringify(rows[0]?.payload)).not.toContain('\\u0000');
    const delta = await settledDelta(before, (d) => expect(d.nulStripped).toBe(1));
    expect(delta.decodeErrors).toBe(0);
  });

  it('the NUL fixture counts each stripped item and its one undecodable item', async () => {
    const before = await readCounts();

    const res = await deliver(fixtureBytes('nul'));

    expect(res.statusCode).toBe(200);
    expect(await inboxRows()).toHaveLength(2);
    await settledDelta(before, (d) => {
      expect(d.nulStripped).toBe(2);
      expect(d.decodeErrors).toBe(1);
    });
  });
});

describe(`${ADR_0007_ROW_8}`, () => {
  const SENTINEL = 'sentinel-signed-body-text-4b7d';

  it('a signature made with another secret answers 401 and is logged without the body or header', async () => {
    const bytes = bytesOf(comment(SENTINEL));
    const header = sign(bytes, 'some-other-secret');

    const res = await postRaw(bytes, { 'x-hub-signature-256': header });

    expect(res.statusCode).toBe(401);
    expect(warnOrWorse(current()).length).toBeGreaterThan(0);
    expect(current().raw()).not.toContain(SENTINEL);
    expect(current().raw()).not.toContain(signatureHex(header));
    await expectNothingStored();
  });

  it('a missing signature answers 401 and is logged without the body', async () => {
    const res = await postRaw(bytesOf(comment(SENTINEL)), {});

    expect(res.statusCode).toBe(401);
    expect(warnOrWorse(current()).length).toBeGreaterThan(0);
    expect(current().raw()).not.toContain(SENTINEL);
    await expectNothingStored();
  });

  it('a signature of a different body answers 401', async () => {
    const bytes = bytesOf(comment('pricing'));

    const res = await postRaw(bytes, {
      'x-hub-signature-256': sign(bytesOf(comment('pricing too')), APP_SECRET),
    });

    expect(res.statusCode).toBe(401);
    await expectNothingStored();
  });

  // The signature is checked before the body is parsed, so a forged non-JSON body is a 401.
  it.each([
    ['no signature', undefined],
    ['a signature made with another secret', 'some-other-secret'],
  ] as const)(
    'a body that is not JSON with %s answers 401 and counts under 401, not 400',
    async (_label, secret) => {
      const bytes = Buffer.from(`{"object":"instagram","entry":[ ${SENTINEL}`, 'utf8');
      const before = await readCounts();

      const res = await postRaw(
        bytes,
        secret === undefined ? {} : { 'x-hub-signature-256': sign(bytes, secret) },
      );

      expect(res.statusCode).toBe(401);
      const delta = await settledDelta(before, (d) => expect(d.acks['401']).toBe(1));
      expect(delta.acks['400']).toBe(0);
      expect(ackSum(delta)).toBe(1);
      expect(current().raw()).not.toContain(SENTINEL);
      await expectNothingStored();
    },
  );

  it('a signed body that is not JSON answers 400 and its text is not logged', async () => {
    const bytes = Buffer.from(`{"object":"instagram","entry":[ ${SENTINEL}`, 'utf8');

    const res = await deliver(bytes);

    expect(res.statusCode).toBe(400);
    expect(current().raw()).not.toContain(SENTINEL);
    await expectNothingStored();
  });

  it.each([
    ['another object type', { object: 'page', entry: [] }],
    ['a missing entry list', { object: 'instagram' }],
    ['a JSON array', []],
  ])('a signed body that is not a Meta envelope (%s) answers 400', async (_label, body) => {
    const res = await deliver(bytesOf(body));

    expect(res.statusCode).toBe(400);
    await expectNothingStored();
  });

  it('a signed empty body answers 400 and counts under status 400', async () => {
    const empty = Buffer.alloc(0);
    const before = await readCounts();

    const res = await deliver(empty);

    expect(res.statusCode).toBe(400);
    const delta = await settledDelta(before, (d) => expect(d.acks['400']).toBe(1));
    expect(ackSum(delta)).toBe(1);
    await expectNothingStored();
  });
});

describe(`${ADR_0007_ROW_6}`, () => {
  const COMMENT_SENTINEL = 'sentinel-comment-text-5e1f';
  const DM_SENTINEL = 'sentinel-dm-text-a83c';

  it('a stored delivery answers 200 without logging its comment text, DM text or signature', async () => {
    const bytes = bytesOf(
      batchWebhook([...comment(COMMENT_SENTINEL).entry, ...dm(DM_SENTINEL).entry]),
    );
    const header = sign(bytes, APP_SECRET);
    const before = await readCounts();

    const res = await postRaw(bytes, { 'x-hub-signature-256': header });

    expect(res.statusCode).toBe(200);
    expect(await inboxRows()).toHaveLength(2);
    // Settled first so lines written from an onResponse hook are in the capture too.
    await settledDelta(before, (d) => expect(d.acks['200']).toBe(1));
    const raw = current().raw();
    expect(current().lines().length).toBeGreaterThan(0);
    expect(raw).not.toContain(COMMENT_SENTINEL);
    expect(raw).not.toContain(DM_SENTINEL);
    expect(raw).not.toContain(signatureHex(header));
  });

  it('a delivery over bodyLimit answers 413 without logging its text or signature', async () => {
    const bytes = bytesOf(comment(`${COMMENT_SENTINEL} ${'x'.repeat(BODY_LIMIT)}`));
    const header = sign(bytes, APP_SECRET);
    const before = await readCounts();

    const res = await postRaw(bytes, { 'x-hub-signature-256': header });

    expect(res.statusCode).toBe(413);
    await settledDelta(before, (d) => expect(d.acks['413']).toBe(1));
    const raw = current().raw();
    expect(current().lines().length).toBeGreaterThan(0);
    expect(raw).not.toContain(COMMENT_SENTINEL);
    expect(raw).not.toContain(signatureHex(header));
  });
});

describe(`${DESIGN_G13}`, () => {
  it('a reply by the account itself keeps parent_id and from.self_ig_scoped_id where Meta puts them', async () => {
    const body = comment('same question', {
      commentId: '18000000000000102',
      parentId: '18000000000000101',
      selfIgScopedId: '5000000000000999',
    });

    const res = await deliver(bytesOf(body));

    expect(res.statusCode).toBe(200);
    const rows = await inboxRows();
    expect(rows).toHaveLength(1);
    expect(rows[0]?.event_kind).toBe('comment');
    expect(rows[0]?.external_id).toBe('18000000000000102');
    // Same placement as tests/fixtures/webhooks/comment-reply.json: both sit inside changes[].value.
    expect(rows[0]?.payload).toMatchObject({
      entry: { id: ACCOUNT },
      item: {
        field: 'comments',
        value: {
          id: '18000000000000102',
          parent_id: '18000000000000101',
          from: { id: '5000000000000101', self_ig_scoped_id: '5000000000000999' },
        },
      },
    });
    await expectOneJobPerRow();
  });
});

describe(`${ADR_0006_RAW_BODY}`, () => {
  it('the signature is checked over the exact bytes received, whitespace included', async () => {
    const pretty = Buffer.from(JSON.stringify(comment('pricing'), null, 2), 'utf8');

    const res = await deliver(pretty);

    expect(res.statusCode).toBe(200);
    expect(await inboxRows()).toHaveLength(1);
  });

  it('a signature over the re-serialized JSON does not match the bytes sent', async () => {
    const body = comment('pricing');
    const pretty = Buffer.from(JSON.stringify(body, null, 2), 'utf8');

    const res = await postRaw(pretty, { 'x-hub-signature-256': sign(bytesOf(body), APP_SECRET) });

    expect(res.statusCode).toBe(401);
    await expectNothingStored();
  });

  it('a content type with a charset parameter still reaches the signed raw body', async () => {
    const bytes = bytesOf(comment('pricing'));

    const res = await postRaw(bytes, {
      'content-type': 'application/json; charset=utf-8',
      'x-hub-signature-256': sign(bytes, APP_SECRET),
    });

    expect(res.statusCode).toBe(200);
    expect(await inboxRows()).toHaveLength(1);
  });

  it('a route outside the webhook plugin still parses JSON', async () => {
    const res = await current().app.inject({
      method: 'POST',
      url: '/json-probe',
      headers: { 'content-type': 'application/json' },
      payload: '{"a":1}',
    });

    expect(res.statusCode).toBe(200);
    expect(res.json()).toEqual({ parsedAsObject: true });
  });
});

describe(`${ADR_0004_RECEIVER}`, () => {
  const CHALLENGE = '1158201444';

  it('a subscribe request with the right verify token answers the challenge as text', async () => {
    const res = await verificationGet({
      'hub.mode': 'subscribe',
      'hub.verify_token': VERIFY_TOKEN,
      'hub.challenge': CHALLENGE,
    });

    expect(res.statusCode).toBe(200);
    expect(res.body).toBe(CHALLENGE);
    expect(res.headers['content-type']).toMatch(/^text\/plain/);
  });

  it.each([
    ['a wrong verify token', { 'hub.mode': 'subscribe', 'hub.verify_token': 'wrong-token' }],
    [
      'a mode other than subscribe',
      { 'hub.mode': 'unsubscribe', 'hub.verify_token': VERIFY_TOKEN },
    ],
    ['no verify token', { 'hub.mode': 'subscribe' }],
    ['an empty verify token', { 'hub.mode': 'subscribe', 'hub.verify_token': '' }],
  ])('%s answers 403 without the challenge', async (_label, query) => {
    const res = await verificationGet({ ...query, 'hub.challenge': CHALLENGE });

    expect(res.statusCode).toBe(403);
    expect(res.body).not.toContain(CHALLENGE);
  });

  it('a subscribe request with the right token but no challenge is refused', async () => {
    const res = await verificationGet({
      'hub.mode': 'subscribe',
      'hub.verify_token': VERIFY_TOKEN,
    });

    // The ADR names only 403 while a query schema would answer 400; both refuse rather than
    // echo an absent challenge.
    expect([400, 403]).toContain(res.statusCode);
  });

  it('the verification handshake does not move webhook_acks_total or webhook_ack_seconds', async () => {
    const before = await readCounts();

    await verificationGet({
      'hub.mode': 'subscribe',
      'hub.verify_token': VERIFY_TOKEN,
      'hub.challenge': CHALLENGE,
    });
    await verificationGet({ 'hub.mode': 'subscribe', 'hub.verify_token': 'wrong-token' });
    // A counted POST afterwards settles any late increment the two GETs could still make.
    const post = await deliver(bytesOf(comment('pricing')));

    expect(post.statusCode).toBe(200);
    const delta = await settledDelta(before, (d) => {
      expect(d.acks['200']).toBe(1);
      expect(d.ackObservations).toBeGreaterThanOrEqual(1);
    });
    expect(ackSum(delta)).toBe(1);
    expect(delta.ackObservations).toBe(1);
  });
});

describe(`${ADR_0001_DUPLICATE}`, () => {
  it('a redelivered request answers 200 and inserts no new row or job', async () => {
    const bytes = fixtureBytes('two-items');
    const first = await deliver(bytes);
    expect(first.statusCode).toBe(200);
    const rowsBefore = await inboxRows();
    const jobsBefore = await jobRows();
    expect(rowsBefore.map((r) => r.external_id)).toEqual([
      '18000000000000005',
      '18000000000000006',
    ]);
    expect(jobsBefore).toHaveLength(2);

    const res = await deliver(bytes);

    expect(res.statusCode).toBe(200);
    expect((await inboxRows()).map((r) => r.id)).toEqual(rowsBefore.map((r) => r.id));
    expect((await jobRows()).map((j) => j.id)).toEqual(jobsBefore.map((j) => j.id));
  });
});

describe(`${ADR_0004_FAST_FAILURE}`, () => {
  const SENTINEL = 'sentinel-db-error-text-9c2a';

  it('a database error answers 500, counts only status 500 and logs the SQLSTATE without detail or where', async () => {
    await refuseInserts('inbox_events');
    const before = await readCounts();

    const res = await deliver(bytesOf(comment(SENTINEL)));

    expect(res.statusCode).toBe(500);
    const delta = await settledDelta(before, (d) => {
      expect(d.acks['500']).toBe(1);
      expect(d.ackObservations).toBe(1);
    });
    expect(delta.acks['200']).toBe(0);
    const logged = current()
      .lines()
      .filter((l) => JSON.stringify(l).includes('P0001'));
    expect(logged.length).toBeGreaterThan(0);
    expect(logged.some(isWarnOrWorse)).toBe(true);
    // DETAIL carries the payload text; WHERE names the trigger function.
    expect(current().raw()).not.toContain(SENTINEL);
    expect(current().raw()).not.toContain('refuse_test_insert');
    expect(res.body).not.toContain(SENTINEL);
    await expectNothingStored();
  });

  it('decode and NUL counters do not move when the ingest transaction fails', async () => {
    await refuseInserts('inbox_events');
    const before = await readCounts();

    const res = await deliver(fixtureBytes('nul'));

    expect(res.statusCode).toBe(500);
    const delta = await settledDelta(before, (d) => expect(d.acks['500']).toBe(1));
    expect(delta.decodeErrors).toBe(0);
    expect(delta.nulStripped).toBe(0);
  });

  it('a pool that cannot connect answers 500, does not count status 200 and logs only the error class', async () => {
    const pool = new pg.Pool({ connectionString: UNREACHABLE_URL, connectionTimeoutMillis: 1000 });
    const deadDb = createDb(pool);
    try {
      // The failure seen directly gives the class to expect and the message that must not leak.
      const probe = await connectFailure(pool);
      const classNames = new Set([probe.name, probe.constructor.name]);

      await withApp({ db: deadDb }, async (dead) => {
        const before = await readCounts();

        const res = await deliver(bytesOf(comment('pricing')), dead.app);

        expect(res.statusCode).toBe(500);
        const delta = await settledDelta(before, (d) => expect(d.acks['500']).toBe(1));
        expect(delta.acks['200']).toBe(0);
        const named = warnOrWorse(dead).filter((l) =>
          [...classNames].some((name) => JSON.stringify(l).includes(`"${name}"`)),
        );
        expect(named.length).toBeGreaterThan(0);
        expect(dead.raw()).not.toContain(probe.message);
      });
    } finally {
      await destroyDb(deadDb);
    }
  });

  it("a slow insert past the plugin's statementTimeoutMs answers 500 and logs SQLSTATE 57014", async () => {
    await slowInboxInserts();

    // The one-second trigger fits the default timeout, so a 500 proves the option is forwarded.
    await withApp({ statementTimeoutMs: SHORT_STATEMENT_TIMEOUT_MS }, async (short) => {
      const before = await readCounts();

      const res = await deliver(bytesOf(comment('pricing')), short.app);

      expect(res.statusCode).toBe(500);
      const delta = await settledDelta(before, (d) => expect(d.acks['500']).toBe(1));
      expect(delta.acks['200']).toBe(0);
      expect(warnOrWorse(short).some((l) => JSON.stringify(l).includes('57014'))).toBe(true);
    });
    await expectNothingStored();
  });
});

describe(`${ADR_0004_ALERTS}`, () => {
  const requests: [AckStatus, () => Promise<{ statusCode: number }>][] = [
    ['200', () => deliver(bytesOf(comment('pricing')))],
    ['400', () => deliver(Buffer.from('not json', 'utf8'))],
    ['401', () => postRaw(bytesOf(comment('pricing')), {})],
    ['413', () => deliver(oversizeBody())],
  ];

  it.each(requests)(
    'a POST answered %s counts once under that status and observes webhook_ack_seconds',
    async (status, send) => {
      const before = await readCounts();

      const res = await send();

      expect(String(res.statusCode)).toBe(status);
      const delta = await settledDelta(before, (d) => {
        expect(d.acks[status]).toBe(1);
        expect(d.ackObservations).toBeGreaterThanOrEqual(1);
      });
      expect(ackSum(delta)).toBe(1);
      expect(delta.ackObservations).toBe(1);
    },
  );
});

describe(`${ADR_0004_BODY_LIMIT}`, () => {
  it('a body over the configured bodyLimit answers 413 and stores nothing', async () => {
    const res = await deliver(oversizeBody());

    expect(res.statusCode).toBe(413);
    await expectNothingStored();
  });

  it('a body exactly at the configured bodyLimit is accepted', async () => {
    const base = bytesOf(comment('')).length;

    const res = await deliver(bytesOf(comment('x'.repeat(BODY_LIMIT - base))));

    expect(res.statusCode).toBe(200);
    expect(await inboxRows()).toHaveLength(1);
  });
});

describe('registration refuses an empty secret or verify token', () => {
  it.each([
    ['appSecret', { appSecret: '' }],
    ['verifyToken', { verifyToken: '' }],
  ] as const)('an empty %s throws an error naming it', async (option, over) => {
    const { logger } = captureLogs();
    const app = Fastify();
    try {
      await expect(app.register(webhookPlugin, pluginOptions(logger, over))).rejects.toThrow(
        option,
      );
    } finally {
      await app.close();
    }
  });
});

describe(`${ADR_0004_INGEST_TX}`, () => {
  function eventsOf(body: unknown) {
    return decodeWebhook(body, { receivedAt: clock.now(), newId: randomUUID }).events;
  }

  it('commits every decoded row together with its process_inbox job', async () => {
    const body: unknown = JSON.parse(fixtureBytes('two-items').toString('utf8'));
    const events = eventsOf(body);

    const result = await ingestRequest(tdb.db, events, STATEMENT_TIMEOUT_MS);

    expect(result).toEqual({ inserted: 2 });
    expect((await inboxRows()).map((r) => r.id).toSorted()).toEqual(
      events.map((e) => e.id).toSorted(),
    );
    await expectOneJobPerRow();
  });

  it('a repeated batch inserts nothing', async () => {
    await ingestRequest(tdb.db, eventsOf(dm('hello', 'mid-repeat-1')), STATEMENT_TIMEOUT_MS);

    const result = await ingestRequest(
      tdb.db,
      eventsOf(dm('hello', 'mid-repeat-1')),
      STATEMENT_TIMEOUT_MS,
    );

    expect(result).toEqual({ inserted: 0 });
    expect(await inboxRows()).toHaveLength(1);
  });

  it('an empty batch inserts nothing', async () => {
    expect(await ingestRequest(tdb.db, [], STATEMENT_TIMEOUT_MS)).toEqual({ inserted: 0 });
    await expectNothingStored();
  });

  it('a failing job insert rolls back the inbox rows and the database error propagates unchanged', async () => {
    await refuseInserts('jobs');

    const error: unknown = await ingestRequest(
      tdb.db,
      eventsOf(comment('pricing')),
      STATEMENT_TIMEOUT_MS,
    ).then(
      () => new Error('expected ingestRequest to reject'),
      (err: unknown) => err,
    );

    expect(pgErrorCode(error)).toBe('P0001');
    // An unwrapped pg error keeps its detail, which only a log line must drop.
    expect(error).toHaveProperty('detail', expect.stringContaining('inboxEventId'));
    await expectNothingStored();
  });

  it('an invalid batch rejects with the ingest RangeError', async () => {
    const [event] = eventsOf(comment('pricing'));
    if (event === undefined) throw new Error('the comment decoded to no event');

    const pending = ingestRequest(tdb.db, [event, event], STATEMENT_TIMEOUT_MS);

    await expect(pending).rejects.toBeInstanceOf(RangeError);
    await expect(pending).rejects.toThrow(/duplicate id/);
    await expectNothingStored();
  });

  it('a statementTimeoutMs of 0 rejects with a RangeError naming it and writes nothing', async () => {
    const pending = ingestRequest(tdb.db, eventsOf(comment('pricing')), 0);

    await expect(pending).rejects.toBeInstanceOf(RangeError);
    await expect(pending).rejects.toThrow(/statementTimeoutMs/);
    await expectNothingStored();
  });

  it('runs under the given statement_timeout, so a slow insert fails with SQLSTATE 57014', async () => {
    await slowInboxInserts();

    const error: unknown = await ingestRequest(
      tdb.db,
      eventsOf(comment('pricing')),
      SHORT_STATEMENT_TIMEOUT_MS,
    ).then(
      () => new Error('expected ingestRequest to reject'),
      (err: unknown) => err,
    );

    expect(pgErrorCode(error)).toBe('57014');
    await expectNothingStored();
  });
});
