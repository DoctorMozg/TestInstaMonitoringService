import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import pino, { type Logger } from 'pino';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { ZodError } from 'zod';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { createQueueDriver } from '../../tests/support/queue-driver.ts';
import { loadConfig } from '#app/config';
import { createJobHandlers, registerAllOnDead } from '#app/handlers';
import { disableAutomationWithMode } from '#management/disable';
import { createFakePlatform } from '#platform/fake/fake-platform';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { TRIGGERS, type CommentEvent } from '#automations/triggers';
import {
  getSendState,
  markAbuse,
  markReauthRequired,
  offboard,
  upsertAccountOnPublish,
  type BucketConfig,
} from '#db/accounts';
import {
  createAutomation,
  disableAutomation,
  publishVersion,
  type AutomationRecord,
} from '#db/automations';
import { sqlOf, withTx, type Tx } from '#db/connection';
import { getLastInboundAt, insertAlias, upsertInboundContact } from '#db/contacts';
import type { RoutingOutcome, SendState } from '#db/enums';
import { getInboxEvent, type InboxEventRecord } from '#db/inbox-events';
import type { UserKey } from '#db/locks';
import { getRun, setRunContact, type RunRecord } from '#db/runs';
import { getWait, insertWait } from '#db/waits';
import { decodeWebhook } from '#ingest/decode';
import { ingest, type IngestEvent } from '#jobs/ingest';
import { metrics } from '#shared/metrics';
import { PostCommit } from '#shared/post-commit';
import { textHash } from '#shared/text';
import { RestartTransaction, withRestart } from '#waits/user-lock';
import { ReparseFailure, routeComment, type RoutingDeps } from './comment-routing.ts';
import { storeEcho } from './echoes.ts';

const ADR_0003_CONCURRENT_DISABLE =
  'ADR-0003 Confirmation: "Concurrent disable and route on one automation: either the run is created before the disable commits and is then cancelled, or routing records `disabled`; no run starts after disable."';
const ADR_0003_DISABLED_BEFORE =
  'ADR-0003 Confirmation: "A comment that only an automation disabled before it arrived would match is recorded `no_match`."';
const ADR_0003_TWO_MATCH =
  'ADR-0003 Confirmation: "Two automations match "pricing": the post-scoped one runs; with equal scope the higher priority runs; the rest are recorded `shadowed`, and the runs view shows it."';
const ADR_0003_VERSIONS =
  'ADR-0003: "Publishing creates an immutable `automation_versions` row; `automations.current_version_id` points at it; new runs use it"';
const ADR_0003_ONCE_KEY =
  'ADR-0003 Confirmation: "The winner is blocked by `once_key`: outcome `deduped`, no run, no fall-through to the second match."';
const ADR_0003_REBIND =
  'ADR-0003 Confirmation: "Rebind `contact_igsid` to a `recipient_id` different from `from.id`, then a second comment from the same `from.id` on the same post: no run, no constraint error."';
const ADR_0003_DUPLICATE =
  'ADR-0003 Confirmation: "Duplicate comment webhook with the same comment id: one run, second recorded `deduped`."';
const ADR_0005_INACTIVE =
  'ADR-0005: "Comments of a `paused_abuse`, `reauth_required` or `offboarded` account are recorded `account_inactive` and start no run."';
const DESIGN_T2_REPARSE =
  'Design flow T2: "it strict-parses every enabled automation of the account (a parse failure reschedules the whole job by 5 min with an alert)"';
const ADR_0007_JSONB =
  'ADR-0007 row 4: "... `jsonb`, each validated by Zod on read at the module boundary."';
const DESIGN_T2_RUN =
  'Design flow T2: "resolves `from.id` through `contact_aliases`, and inserts the run `active` with `trigger_key`, `once_key`, `trigger_author_id`, `trigger_comment_at`, the pinned version and the alias-resolved `contact_igsid`" ... "It enqueues `execute_step` (`step:<run_id>:<cursor_seq>`, with `account_id`)"';
const ADR_0005_SELF = 'ADR-0005: "`self_ig_scoped_id` events are dropped before matching."';
const ADR_0005_ECHOES =
  'ADR-0005: "The router stores `is_echo` events only in `outbound_echoes(mid UNIQUE, ..." ... "They never create `unmatched` rows, never route to waits and never update `contacts.last_inbound_at`"';

// Values from tests/fixtures/webhooks/comment.json and echo.json.
const ACCT = '17841400000000001';
const ENTRY_TIME = 1767225000;
const POST = '17900000000000001';
const FROM = '5000000000000001';
const COMMENT_ID = '18000000000000001';
const COMMENT_TEXT = 'pricing please';
const COMMENT_AT = new Date('2025-12-31T23:55:00.000Z');
const ECHO_MID = 'aWdfZAG1faXRlbToxOkVDSE8wMDE';
const ECHO_RECIPIENT = '5000000000000001';
const ECHO_TEXT = 'What is your email?';
// echo.json's message.timestamp (1767225480000 ms).
const ECHO_AT = new Date('2025-12-31T23:58:00.000Z');
// Stands in for attachment content, which must never reach a log line.
const ATTACHMENT_URL = 'https://lookaside.example/ig_messaging_cdn/asset-1';

const OTHER_ACCT = '17841400000000002';
const UNLISTED_POST = '17900000000000009';
const SECOND_COMMENT_ID = '18000000000000099';
const PARENT_COMMENT_ID = '18000000000000000';
const UNMATCHED_TEXT = 'nice photo';
const T0 = new Date('2026-01-01T00:00:00.000Z');
const T_ROUTE = new Date('2026-01-01T06:00:00.000Z');
const MINUTE_MS = 60_000;
const BOUND = 'igsid-bound';
const BLOCK_DEADLINE_MS = 10_000;
const POLL_INTERVAL_MS = 10;
const BUCKETS: BucketConfig = {
  prCapacity: 20,
  prRefillPerHour: 700,
  sendCapacity: 10,
  sendRefillPerSecond: 2,
};

type DefinitionFixture = 'reference-flow' | 'post-scoped';
type Definition = Record<string, unknown> & { trigger: Record<string, unknown> };
type CommentValue = Record<string, unknown> & { from: Record<string, unknown> };
type CommentWebhook = { entry: { changes: { value: CommentValue }[] }[] };
type EchoWebhook = {
  entry: { messaging: { recipient?: unknown; message: Record<string, unknown> }[] }[];
};
type CommentOver = {
  id?: string;
  text?: string;
  mediaId?: string;
  parentId?: string;
  selfIgScopedId?: string;
};
type Line = Record<string, unknown>;
type Capture = { logger: Logger; lines(): Line[]; raw(): string };
type Started<T> = { pid: Promise<number>; done: Promise<T>; isSettled(): boolean };
type Held<T> = Started<T> & { ready: Promise<T>; release(): void };
type StepJobRow = {
  dedupe_key: string | null;
  account_id: string | null;
  run_at: Date;
  payload: unknown;
};
type EchoRow = {
  mid: string;
  account_id: string;
  recipient_igsid: string;
  text_hash: string;
  sent_at: Date;
  claimed_by_step_execution_id: string | null;
};
type RouteAttempt = {
  error: unknown;
  runIds: { id: string }[];
  stepJobIds: { id: string }[];
  row: InboxEventRecord | null;
};

let tdb: TestDatabase;
let clock: FakeClock;
let capture: Capture;
let deps: RoutingDeps;
let commentTexts: Set<string>;

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
});

beforeEach(async () => {
  await tdb.reset();
  clock = new FakeClock(T0);
  capture = captureLog();
  commentTexts = new Set([COMMENT_TEXT, ECHO_TEXT]);
  deps = {
    hooks: testDeadHooks,
    db: tdb.db,
    clock,
    log: capture.logger,
    config: { skewMs: 5_000, queueCap: 3, promotion: { quietMs: 30_000, skewMs: 5_000 } },
  };
});

// Message text is personal data: no log line of any routing test may carry it.
afterEach(() => {
  const raw = capture.raw();
  const leaked = [...commentTexts].filter((text) => raw.includes(text));
  if (leaked.length > 0) throw new Error(`log output carries message text: ${leaked.join(', ')}`);
});

function inTx<T>(fn: (tx: Tx) => Promise<T>): Promise<T> {
  return withTx(tdb.db, fn);
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined) {
    throw new Error(`expected ${what}, got ${String(value)}`);
  }
  return value;
}

function readJson(path: string): unknown {
  return JSON.parse(readFileSync(new URL(`../../tests/fixtures/${path}`, import.meta.url), 'utf8'));
}

// Each read parses the file again, so a test may change the result freely.
function definition(name: DefinitionFixture, trigger: Record<string, unknown> = {}): Definition {
  const def = readJson(`definitions/${name}.json`) as Definition;
  return { ...def, trigger: { ...def.trigger, ...trigger } };
}

// Also registers an overridden text with the afterEach log guard.
function commentWebhook(over: CommentOver = {}): unknown {
  const body = readJson('webhooks/comment.json') as CommentWebhook;
  const value = required(body.entry[0]?.changes[0]?.value, 'the fixture comment');
  if (over.id !== undefined) value['id'] = over.id;
  if (over.text !== undefined) {
    value['text'] = over.text;
    commentTexts.add(over.text);
  }
  if (over.mediaId !== undefined) value['media'] = { id: over.mediaId };
  if (over.parentId !== undefined) value['parent_id'] = over.parentId;
  if (over.selfIgScopedId !== undefined) value.from['self_ig_scoped_id'] = over.selfIgScopedId;
  return body;
}

async function ingestBody(body: unknown): Promise<{ events: IngestEvent[]; inserted: number }> {
  const { events } = decodeWebhook(body, { receivedAt: clock.now(), newId: randomUUID });
  const { inserted } = await inTx((tx) => ingest(tx, events));
  return { events, inserted };
}

async function store(body: unknown): Promise<InboxEventRecord> {
  const { events, inserted } = await ingestBody(body);
  expect(inserted).toBe(1);
  const decoded = required(events[0], 'a decoded event');
  return required(await inTx((tx) => getInboxEvent(tx, decoded.id)), 'the stored inbox row');
}

function storeComment(over: CommentOver = {}): Promise<InboxEventRecord> {
  return store(commentWebhook(over));
}

// Each automation is a minute younger than the previous one, so created_at never ties by accident.
async function addAutomation(
  name: string,
  def: Definition,
  priority?: number,
  accountId = ACCT,
): Promise<AutomationRecord> {
  const now = clock.now();
  clock.advance(MINUTE_MS);
  const { automation } = await inTx((tx) =>
    createAutomation(tx, {
      id: randomUUID(),
      accountId,
      name,
      versionId: randomUUID(),
      definition: def,
      now,
      ...(priority === undefined ? {} : { priority }),
    }),
  );
  return automation;
}

// A step type no reader knows, so the strict re-parse fails; the keyword does not match the fixture comment.
async function breakDefinition(automation: AutomationRecord): Promise<void> {
  const unknownStepDefinition = {
    ...definition('reference-flow', { keywords: ['guide'] }),
    steps: [{ id: 'beam', type: 'teleport_step' }],
  };
  await tdb.sql
    .updateTable('automation_versions')
    .set({ definition: sql`CAST(${JSON.stringify(unknownStepDefinition)} AS jsonb)` })
    .where('id', '=', automation.currentVersionId)
    .execute();
}

async function route(event: InboxEventRecord): Promise<RoutingOutcome | null> {
  const post = new PostCommit();
  const outcome = await inTx((tx) => routeComment(tx, deps, event, post));
  post.flush();
  return outcome;
}

// Reads the state inside the same transaction, so "writes nothing" does not rely on a rollback.
function routeCapturingError(event: InboxEventRecord): Promise<RouteAttempt> {
  return inTx(async (tx) => {
    const error = await routeComment(tx, deps, event, new PostCommit()).then(
      () => null,
      (err: unknown) => err,
    );
    const q = sqlOf(tx);
    return {
      error,
      runIds: await q.selectFrom('runs').select('id').execute(),
      stepJobIds: await q
        .selectFrom('jobs')
        .select('id')
        .where('kind', '=', 'execute_step')
        .execute(),
      row: await getInboxEvent(tx, event.id),
    };
  });
}

async function runs(): Promise<RunRecord[]> {
  const rows = await tdb.sql.selectFrom('runs').select('id').orderBy('created_at').execute();
  return Promise.all(rows.map(async (r) => required(await inTx((tx) => getRun(tx, r.id)), 'run')));
}

async function firstRun(): Promise<RunRecord> {
  return required((await runs())[0], 'a run');
}

function stepJobs(): Promise<StepJobRow[]> {
  return tdb.sql
    .selectFrom('jobs')
    .select(['dedupe_key', 'account_id', 'run_at', 'payload'])
    .where('kind', '=', 'execute_step')
    .execute();
}

async function reparseFailures(): Promise<number> {
  const { values } = await metrics.definitionReparseFailuresTotal.get();
  return values[0]?.value ?? 0;
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === 'object' && !Array.isArray(v);
}

// Plain pino without redaction, so a leaked comment text is not masked.
function captureLog(): Capture {
  const chunks: string[] = [];
  const logger = pino({ level: 'debug' }, { write: (s: string) => void chunks.push(s) });
  const raw = (): string => chunks.join('');
  const lines = (): Line[] =>
    raw()
      .split('\n')
      .filter((l) => l !== '')
      .map((l) => {
        const parsed: unknown = JSON.parse(l);
        if (!isRecord(parsed)) throw new Error(`log line is not a JSON object: ${l}`);
        return parsed;
      });
  return { logger, lines, raw };
}

function shadowedLines(): Line[] {
  return capture.lines().filter((l) => 'shadowed_automation_ids' in l);
}

function shadowedLine(): Line {
  return required(shadowedLines()[0], 'a log line with shadowed_automation_ids');
}

async function backendPid(tx: Tx): Promise<number> {
  const { rows } = await sql<{ pid: number }>`SELECT pg_backend_pid() AS pid`.execute(sqlOf(tx));
  return required(rows[0], 'a backend pid row').pid;
}

// Polls from a third connection until the tx waits on a lock; the interval only paces polling.
async function blockersOf(started: Started<unknown>): Promise<number[]> {
  const pid = await started.pid;
  const signal = AbortSignal.timeout(BLOCK_DEADLINE_MS);
  for (;;) {
    if (started.isSettled()) {
      // Surfaces the tx's real error; a tx that committed was never blocked.
      await started.done;
      throw new Error(`backend ${String(pid)} finished without waiting on a lock`);
    }
    const { rows } = await sql<{
      pids: number[];
    }>`SELECT pg_blocking_pids(${pid}) AS pids`.execute(tdb.sql);
    const pids = rows[0]?.pids ?? [];
    if (pids.length > 0) return pids;
    if (signal.aborted) {
      throw new Error(
        `backend ${String(pid)} was not blocked within ${String(BLOCK_DEADLINE_MS)} ms`,
      );
    }
    await delay(POLL_INTERVAL_MS);
  }
}

function startTx<T>(work: (tx: Tx) => Promise<T>): Started<T> {
  const pid = Promise.withResolvers<number>();
  // The same error also rejects `done`, so an unobserved `pid` must not add an unhandled rejection.
  void pid.promise.catch(() => undefined);
  let settled = false;
  const done = withTx(tdb.db, async (tx) => {
    pid.resolve(await backendPid(tx));
    return work(tx);
  });
  void done.then(
    () => {
      settled = true;
    },
    (err: unknown) => {
      settled = true;
      pid.reject(err);
    },
  );
  return { pid: pid.promise, done, isSettled: () => settled };
}

// Runs work, then keeps the transaction (and its locks) open until release().
function holdTx<T>(work: (tx: Tx) => Promise<T>): Held<T> {
  const ready = Promise.withResolvers<T>();
  const gate = Promise.withResolvers<undefined>();
  const started = startTx(async (tx) => {
    const value = await work(tx);
    ready.resolve(value);
    await gate.promise;
    return value;
  });
  void started.done.catch((err: unknown) => {
    ready.reject(err);
  });
  return { ...started, ready: ready.promise, release: () => gate.resolve(undefined) };
}

// A fresh collector per attempt, as withRestart requires; only the committed one is flushed.
async function routeWithRestart(event: InboxEventRecord): Promise<RoutingOutcome | null> {
  let post = new PostCommit();
  const outcome = await withRestart(tdb.db, (tx) => {
    post = new PostCommit();
    return routeComment(tx, deps, event, post);
  });
  post.flush();
  return outcome;
}

// Like startTx under withRestart; every attempt's collector is kept so a test can flush them one by one.
function startRoutingWithRestart(
  event: InboxEventRecord,
): Started<RoutingOutcome | null> & { posts: PostCommit[] } {
  const pid = Promise.withResolvers<number>();
  // The same error also rejects `done`, so an unobserved `pid` must not add an unhandled rejection.
  void pid.promise.catch(() => undefined);
  const posts: PostCommit[] = [];
  let settled = false;
  const done = withRestart(tdb.db, async (tx) => {
    const post = new PostCommit();
    posts.push(post);
    // Only the first attempt's pid counts: later resolves are no-ops.
    pid.resolve(await backendPid(tx));
    return routeComment(tx, deps, event, post);
  });
  void done.then(
    () => {
      settled = true;
    },
    (err: unknown) => {
      settled = true;
      pid.reject(err);
    },
  );
  return { pid: pid.promise, done, isSettled: () => settled, posts };
}

describe(`${ADR_0003_CONCURRENT_DISABLE}`, () => {
  let automation: AutomationRecord;
  let event: InboxEventRecord;

  beforeEach(async () => {
    automation = await addAutomation('Pricing', definition('reference-flow'));
    event = await storeComment();
  });

  it('a run created before the disable commits is then cancelled', async () => {
    const routing = holdTx((tx) => routeComment(tx, deps, event, new PostCommit()));
    const inFlight: Promise<unknown>[] = [routing.done];
    try {
      expect(await routing.ready).toBe('started');
      const disabling = startTx((tx) =>
        disableAutomationWithMode(tx, {
          accountId: ACCT,
          automationId: automation.id,
          mode: 'cancel_in_flight',
          now: clock.now(),
          newId: randomUUID,
        }),
      );
      inFlight.push(disabling.done);
      expect(await blockersOf(disabling)).toContain(await routing.pid);
      routing.release();
      await routing.done;
      const disabled = required(await disabling.done, 'the disabled automation');
      expect(disabled.requestId).not.toBeNull();
    } finally {
      routing.release();
      await Promise.allSettled(inFlight);
    }
    const run = await firstRun();
    expect(run.automationId).toBe(automation.id);
    expect(run.status).toBe('active');
    const config = loadConfig({ DATABASE_URL: tdb.url, PLATFORM_ADAPTER: 'fake' }, 'worker');
    const hooks = registerAllOnDead({ log: capture.logger, config, clock });
    const handlers = createJobHandlers({
      db: tdb.db,
      clock,
      log: capture.logger,
      gateway: createFakePlatform({ clock }).gateway,
      config,
      hooks,
    });
    const driver = createQueueDriver({ db: tdb.db, clock, log: capture.logger, handlers, hooks });
    expect(await driver.runKind('cancel_runs')).toBe(1);
    expect(await inTx((tx) => getRun(tx, run.id))).toMatchObject({
      status: 'cancelled',
      endReason: 'cancelled',
    });
  });

  it('routing that reaches the winner after the disable took its lock records `disabled` and starts no run', async () => {
    const disabling = holdTx((tx) => disableAutomation(tx, ACCT, automation.id, 'stop_new_runs'));
    const inFlight: Promise<unknown>[] = [disabling.done];
    try {
      await disabling.ready;
      const routing = startTx((tx) => routeComment(tx, deps, event, new PostCommit()));
      inFlight.push(routing.done);
      expect(await blockersOf(routing)).toContain(await disabling.pid);
      disabling.release();
      expect(await routing.done).toBe('disabled');
    } finally {
      disabling.release();
      await Promise.allSettled(inFlight);
    }
    expect(await runs()).toEqual([]);
    expect(await stepJobs()).toEqual([]);
  });
});

describe(`${ADR_0003_VERSIONS}`, () => {
  let automation: AutomationRecord;
  let event: InboxEventRecord;

  beforeEach(async () => {
    automation = await addAutomation('Pricing', definition('reference-flow'), 5);
    event = await storeComment();
  });

  it('a publish that commits while routing waits on the automation lock restarts routing, and the retry matches the new version', async () => {
    const v2 = randomUUID();
    // The new version drops "pricing", so a run pinned to it would start on a trigger the comment never matched.
    const publishing = holdTx((tx) =>
      publishVersion(tx, {
        automationId: automation.id,
        accountId: ACCT,
        versionId: v2,
        definition: definition('reference-flow', { keywords: ['guide'] }),
        now: clock.now(),
      }),
    );
    const inFlight: Promise<unknown>[] = [publishing.done];
    let error: unknown;
    try {
      await publishing.ready;
      const routing = startTx((tx) => routeComment(tx, deps, event, new PostCommit()));
      inFlight.push(routing.done);
      expect(await blockersOf(routing)).toContain(await publishing.pid);
      publishing.release();
      await publishing.done;
      error = await routing.done.then(
        () => null,
        (err: unknown) => err,
      );
    } finally {
      publishing.release();
      await Promise.allSettled(inFlight);
    }

    if (!(error instanceof RestartTransaction))
      throw new Error(`expected RestartTransaction, got ${String(error)}`);
    expect(error.message).toContain(automation.id);
    expect(error.message).toContain(v2);
    expect(await runs()).toEqual([]);
    expect(await stepJobs()).toEqual([]);
    expect(await routeWithRestart(event)).toBe('no_match');
    expect(await runs()).toEqual([]);
  });

  it('routing under withRestart resolves on the second attempt and pins the run to the published version', async () => {
    const fallback = await addAutomation('Fallback', definition('reference-flow'), 0);
    const v2 = randomUUID();
    const publishing = holdTx((tx) =>
      publishVersion(tx, {
        automationId: automation.id,
        accountId: ACCT,
        versionId: v2,
        definition: definition('reference-flow', { keywords: ['pricing', 'price'] }),
        now: clock.now(),
      }),
    );
    const inFlight: Promise<unknown>[] = [publishing.done];
    let outcome: RoutingOutcome | null | undefined;
    let posts: PostCommit[] = [];
    try {
      await publishing.ready;
      const routing = startRoutingWithRestart(event);
      inFlight.push(routing.done);
      posts = routing.posts;
      expect(await blockersOf(routing)).toContain(await publishing.pid);
      publishing.release();
      await publishing.done;
      outcome = await routing.done;
    } finally {
      publishing.release();
      await Promise.allSettled(inFlight);
    }

    expect(outcome).toBe('started');
    expect(posts).toHaveLength(2);
    const [run, ...rest] = await runs();
    expect(rest).toEqual([]);
    const started = required(run, 'the run');
    expect(started).toMatchObject({ automationId: automation.id, automationVersionId: v2 });
    const jobs = await stepJobs();
    expect(jobs).toHaveLength(1);
    expect(jobs[0]?.dedupe_key).toBe(`step:${started.id}:0`);
    // A restarted attempt must not leave a stale shadowed line behind.
    posts[0]?.flush();
    expect(capture.lines()).toEqual([]);
    posts[1]?.flush();
    expect(shadowedLine()).toMatchObject({
      inbox_event_id: event.id,
      winner_automation_id: automation.id,
      shadowed_automation_ids: [fallback.id],
    });
    expect(shadowedLines()).toHaveLength(1);
    expect(capture.lines().filter((l) => l['run_id'] === started.id)).toHaveLength(1);
  });

  it('a publish and a disable committed together while routing waits on the lock record `disabled` without a restart and log the losers as shadowed', async () => {
    const fallback = await addAutomation('Fallback', definition('reference-flow'), 0);
    // v2 still matches, so only the disable decides the outcome; a version check on a disabled winner would restart.
    const publishingAndDisabling = holdTx(async (tx) => {
      await publishVersion(tx, {
        automationId: automation.id,
        accountId: ACCT,
        versionId: randomUUID(),
        definition: definition('reference-flow', { keywords: ['pricing', 'price'] }),
        now: clock.now(),
      });
      return disableAutomation(tx, ACCT, automation.id, 'stop_new_runs');
    });
    const inFlight: Promise<unknown>[] = [publishingAndDisabling.done];
    const post = new PostCommit();
    try {
      await publishingAndDisabling.ready;
      // Plain startTx has no retry, so a RestartTransaction would reject `done`.
      const routing = startTx((tx) => routeComment(tx, deps, event, post));
      inFlight.push(routing.done);
      expect(await blockersOf(routing)).toContain(await publishingAndDisabling.pid);
      publishingAndDisabling.release();
      await publishingAndDisabling.done;
      expect(await routing.done).toBe('disabled');
    } finally {
      publishingAndDisabling.release();
      await Promise.allSettled(inFlight);
    }

    expect(await runs()).toEqual([]);
    expect(await stepJobs()).toEqual([]);
    post.flush();
    expect(shadowedLines()).toHaveLength(1);
    expect(shadowedLine()).toMatchObject({
      inbox_event_id: event.id,
      winner_automation_id: automation.id,
      shadowed_automation_ids: [fallback.id],
    });
  });
});

describe(`${ADR_0003_DISABLED_BEFORE}`, () => {
  it('records `no_match` when the only matching automation was disabled first', async () => {
    const automation = await addAutomation('Pricing', definition('reference-flow'));
    await inTx((tx) => disableAutomation(tx, ACCT, automation.id, 'stop_new_runs'));

    expect(await route(await storeComment())).toBe('no_match');
    expect(await runs()).toEqual([]);
  });

  it('records `no_match` when no enabled automation has the keyword', async () => {
    await addAutomation('Pricing', definition('reference-flow'));

    expect(await route(await storeComment({ text: UNMATCHED_TEXT }))).toBe('no_match');
    expect(await runs()).toEqual([]);
    expect(await stepJobs()).toEqual([]);
  });
});

describe(`${ADR_0003_TWO_MATCH}`, () => {
  it('the post-scoped automation runs and the all-posts one is logged as shadowed', async () => {
    // Older and higher priority, so only scope can make it lose.
    const allPosts = await addAutomation('Default', definition('reference-flow'), 10);
    const scoped = await addAutomation('This post', definition('post-scoped'), 0);
    const event = await storeComment();

    expect(await route(event)).toBe('started');

    const [run, ...rest] = await runs();
    expect(rest).toEqual([]);
    expect(required(run, 'the winner run').automationId).toBe(scoped.id);
    const line = shadowedLine();
    expect(line['level']).toBe(pino.levels.values['info']);
    expect(line['inbox_event_id']).toBe(event.id);
    expect(line['winner_automation_id']).toBe(scoped.id);
    expect(line['shadowed_automation_ids']).toEqual([allPosts.id]);
  });

  it('with equal scope the higher priority runs', async () => {
    const low = await addAutomation('Low', definition('reference-flow'), 0);
    const high = await addAutomation('High', definition('reference-flow'), 5);
    const event = await storeComment();

    expect(await route(event)).toBe('started');

    expect((await runs()).map((r) => r.automationId)).toEqual([high.id]);
    expect(shadowedLine()).toMatchObject({
      inbox_event_id: event.id,
      winner_automation_id: high.id,
      shadowed_automation_ids: [low.id],
    });
  });

  it('every losing match is logged as shadowed', async () => {
    const a = await addAutomation('A', definition('reference-flow'), 0);
    const b = await addAutomation('B', definition('reference-flow'), 3);
    const scoped = await addAutomation('Scoped', definition('post-scoped'));

    expect(await route(await storeComment())).toBe('started');

    const line = shadowedLine();
    expect(line['winner_automation_id']).toBe(scoped.id);
    const shadowed = line['shadowed_automation_ids'];
    expect(shadowed).toHaveLength(2);
    expect(shadowed).toEqual(expect.arrayContaining([a.id, b.id]));
  });

  it('a single match logs no shadowed line', async () => {
    await addAutomation('Pricing', definition('reference-flow'));

    expect(await route(await storeComment())).toBe('started');

    expect(shadowedLines()).toEqual([]);
  });

  it('a post-scoped automation does not match a comment on a post outside its list', async () => {
    const allPosts = await addAutomation('Default', definition('reference-flow'));
    await addAutomation('This post', definition('post-scoped'), 10);

    expect(await route(await storeComment({ mediaId: UNLISTED_POST }))).toBe('started');

    expect((await runs()).map((r) => r.automationId)).toEqual([allPosts.id]);
  });

  it('an automation of another account that also matches is neither run nor logged as shadowed', async () => {
    const own = await addAutomation('Pricing', definition('reference-flow'));
    // Post-scoped and higher priority, so it would win if routing ignored the account.
    await addAutomation('Other account', definition('post-scoped'), 10, OTHER_ACCT);

    expect(await route(await storeComment())).toBe('started');

    expect((await runs()).map((r) => r.automationId)).toEqual([own.id]);
    expect(shadowedLines()).toEqual([]);
  });

  it('a winner disabled while routing waits on its lock records `disabled` and still logs the losing automations as shadowed', async () => {
    const pricing = await addAutomation('Pricing', definition('reference-flow'), 5);
    const fallback = await addAutomation('Fallback', definition('reference-flow'), 0);
    const event = await storeComment();
    // Disabled concurrently: an automation disabled before routing starts is never loaded at all.
    const disabling = holdTx((tx) => disableAutomation(tx, ACCT, pricing.id, 'stop_new_runs'));
    const inFlight: Promise<unknown>[] = [disabling.done];
    const post = new PostCommit();
    try {
      await disabling.ready;
      const routing = startTx((tx) => routeComment(tx, deps, event, post));
      inFlight.push(routing.done);
      expect(await blockersOf(routing)).toContain(await disabling.pid);
      disabling.release();
      expect(await routing.done).toBe('disabled');
    } finally {
      disabling.release();
      await Promise.allSettled(inFlight);
    }

    expect(await runs()).toEqual([]);
    expect(await stepJobs()).toEqual([]);
    post.flush();
    expect(shadowedLines()).toHaveLength(1);
    expect(shadowedLine()).toMatchObject({
      inbox_event_id: event.id,
      winner_automation_id: pricing.id,
      shadowed_automation_ids: [fallback.id],
    });
  });
});

describe(`${ADR_0003_ONCE_KEY}`, () => {
  it('a second comment by the same user on the same post is `deduped` and the loser does not take over', async () => {
    await addAutomation('Default', definition('reference-flow'));
    const scoped = await addAutomation('This post', definition('post-scoped'));
    expect(await route(await storeComment())).toBe('started');

    expect(await route(await storeComment({ id: SECOND_COMMENT_ID }))).toBe('deduped');

    expect((await runs()).map((r) => r.automationId)).toEqual([scoped.id]);
    expect(await stepJobs()).toHaveLength(1);
  });
});

describe(`${ADR_0003_REBIND}`, () => {
  it('the second comment is `deduped` without a constraint error', async () => {
    await addAutomation('Pricing', definition('reference-flow'));
    expect(await route(await storeComment())).toBe('started');
    const first = await firstRun();
    await inTx(async (tx) => {
      await setRunContact(tx, first.id, BOUND);
      await insertAlias(tx, {
        id: randomUUID(),
        platform: 'instagram',
        accountId: ACCT,
        commentAuthorId: FROM,
        igsid: BOUND,
      });
    });

    expect(await route(await storeComment({ id: SECOND_COMMENT_ID }))).toBe('deduped');

    const all = await runs();
    expect(all.map((r) => r.id)).toEqual([first.id]);
    expect(all[0]?.contactIgsid).toBe(BOUND);
  });
});

describe(`${ADR_0003_DUPLICATE}`, () => {
  it('the second webhook stores no row, and routing the same comment again records `deduped`', async () => {
    await addAutomation('Pricing', definition('reference-flow'));
    const event = await storeComment();

    // Ingest drops the second webhook, so the duplicate can only reach routing as the same row again.
    expect((await ingestBody(commentWebhook())).inserted).toBe(0);
    expect(await route(event)).toBe('started');
    expect(await route(event)).toBe('deduped');

    expect(await runs()).toHaveLength(1);
    expect(await stepJobs()).toHaveLength(1);
  });
});

describe(`${ADR_0005_INACTIVE}`, () => {
  type InactiveState = Exclude<SendState, 'active'>;
  const ENTER_STATE: Record<InactiveState, (tx: Tx) => Promise<unknown>> = {
    paused_abuse: (tx) => markAbuse(tx, { accountId: ACCT, reason: 'abuse_warning' }),
    reauth_required: (tx) => markReauthRequired(tx, { accountId: ACCT, reason: 'token_expired' }),
    offboarded: (tx) => offboard(tx, { accountId: ACCT }),
  };
  const STATES = Object.keys(ENTER_STATE) as InactiveState[];

  async function enterState(state: InactiveState): Promise<void> {
    await inTx(async (tx) => {
      await upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: ACCT,
        now: T0,
        buckets: BUCKETS,
      });
      await ENTER_STATE[state](tx);
    });
    expect(await inTx((tx) => getSendState(tx, ACCT))).toBe(state);
  }

  it.each(STATES)(
    'a comment of a `%s` account records `account_inactive` and starts no run',
    async (state) => {
      await addAutomation('Pricing', definition('reference-flow'));
      await enterState(state);

      expect(await route(await storeComment())).toBe('account_inactive');

      expect(await runs()).toEqual([]);
      expect(await stepJobs()).toEqual([]);
    },
  );

  it.each(STATES)(
    'a `%s` account is checked before matching: a comment no automation matches is still `account_inactive`',
    async (state) => {
      await addAutomation('Pricing', definition('reference-flow'));
      await enterState(state);

      expect(await route(await storeComment({ text: UNMATCHED_TEXT }))).toBe('account_inactive');
    },
  );

  it('an inactive account with no automations at all records `account_inactive`', async () => {
    await enterState('paused_abuse');

    expect(await route(await storeComment())).toBe('account_inactive');
  });

  it('a self comment on an inactive account is dropped first and returns null', async () => {
    await addAutomation('Pricing', definition('reference-flow'));
    await enterState('paused_abuse');

    expect(await route(await storeComment({ selfIgScopedId: ACCT }))).toBeNull();
  });

  it('the account is checked before the re-parse: a broken stored definition still records `account_inactive`', async () => {
    await breakDefinition(await addAutomation('Guide', definition('reference-flow')));
    await enterState('paused_abuse');

    expect(await route(await storeComment())).toBe('account_inactive');
  });

  it('an account without an accounts row is not inactive', async () => {
    await addAutomation('Pricing', definition('reference-flow'));
    expect(await inTx((tx) => getSendState(tx, ACCT))).toBeNull();

    expect(await route(await storeComment())).toBe('started');
  });
});

describe(`${DESIGN_T2_REPARSE}`, () => {
  it('a stored definition that no longer parses throws ReparseFailure naming that automation, its version and the failing paths, and writes nothing', async () => {
    // Would win if the broken automation were skipped instead of failing the whole comment.
    await addAutomation('Pricing', definition('reference-flow'));
    const broken = await addAutomation('Guide', definition('reference-flow'));
    await breakDefinition(broken);
    const event = await storeComment();
    const failuresBefore = await reparseFailures();

    const observed = await routeCapturingError(event);

    const { error } = observed;
    if (!(error instanceof ReparseFailure))
      throw new Error(`expected ReparseFailure, got ${String(error)}`);
    expect(error.automationId).toBe(broken.id);
    expect(error.versionId).toBe(broken.currentVersionId);
    // Paths only: the unknown step type is a definition value and must not leak.
    expect(error.issuePaths).toEqual(['steps.0.type']);
    expect(error.message).toContain(broken.id);
    expect(error.message).toContain(broken.currentVersionId);
    expect(error.message).not.toContain('teleport_step');
    expect(observed.runIds).toEqual([]);
    expect(observed.stepJobIds).toEqual([]);
    expect(observed.row?.routingOutcome).toBeNull();
    // The dispatcher counts the failure after its release commits.
    expect(await reparseFailures()).toBe(failuresBefore);
  });
});

describe(`${ADR_0007_JSONB}`, () => {
  // Stored as decoded comments are, but with an item the routing boundary must reject.
  async function storeCommentItem(item: unknown): Promise<InboxEventRecord> {
    const event: IngestEvent = {
      id: randomUUID(),
      jobId: randomUUID(),
      platform: 'instagram',
      accountId: ACCT,
      eventKind: 'comment',
      externalId: COMMENT_ID,
      eventAt: COMMENT_AT,
      receivedAt: clock.now(),
      senderId: FROM,
      payload: { entry: { id: ACCT, time: ENTRY_TIME }, item },
      decodeError: null,
    };
    const { inserted } = await inTx((tx) => ingest(tx, [event]));
    expect(inserted).toBe(1);
    return required(await inTx((tx) => getInboxEvent(tx, event.id)), 'the stored inbox row');
  }

  const MALFORMED_ITEMS: [string, unknown][] = [
    [
      'has no `media`',
      { field: 'comments', value: { id: COMMENT_ID, text: COMMENT_TEXT, from: { id: FROM } } },
    ],
    [
      'has a non-string `text`',
      {
        field: 'comments',
        value: { id: COMMENT_ID, text: 42, from: { id: FROM }, media: { id: POST } },
      },
    ],
  ];

  it.each(MALFORMED_ITEMS)(
    'a comment row whose stored item %s makes routing throw a ZodError and write nothing',
    async (_, item) => {
      await addAutomation('Pricing', definition('reference-flow'));
      const event = await storeCommentItem(item);

      const observed = await routeCapturingError(event);

      // The schema's own error, not ReparseFailure: a bad decoded row must retry and dead-letter, not ask for a release.
      expect(observed.error).toBeInstanceOf(ZodError);
      expect(observed.runIds).toEqual([]);
      expect(observed.stepJobIds).toEqual([]);
      expect(observed.row?.routingOutcome).toBeNull();
    },
  );
});

describe(`${DESIGN_T2_RUN}`, () => {
  it('inserts the run with the trigger columns, the current version and the alias-resolved contact', async () => {
    const automation = await addAutomation('Pricing', definition('reference-flow'));
    const v2 = randomUUID();
    await inTx((tx) =>
      publishVersion(tx, {
        automationId: automation.id,
        accountId: ACCT,
        versionId: v2,
        definition: definition('reference-flow', { keywords: ['pricing', 'price'] }),
        now: clock.now(),
      }),
    );
    await inTx((tx) =>
      insertAlias(tx, {
        id: randomUUID(),
        platform: 'instagram',
        accountId: ACCT,
        commentAuthorId: FROM,
        igsid: BOUND,
      }),
    );
    const event = await storeComment({ parentId: PARENT_COMMENT_ID });
    clock.set(T_ROUTE);
    const comment: CommentEvent = {
      commentId: COMMENT_ID,
      parentCommentId: PARENT_COMMENT_ID,
      postId: POST,
      fromId: FROM,
      text: COMMENT_TEXT,
      eventAt: COMMENT_AT,
    };
    const trigger = TRIGGERS['comment.keyword'];

    expect(await route(event)).toBe('started');

    const [run, ...rest] = await runs();
    expect(rest).toEqual([]);
    expect(required(run, 'the run')).toMatchObject({
      automationId: automation.id,
      automationVersionId: v2,
      platform: 'instagram',
      accountId: ACCT,
      triggerCommentId: COMMENT_ID,
      triggerParentCommentId: PARENT_COMMENT_ID,
      postId: POST,
      contactIgsid: BOUND,
      triggerAuthorId: FROM,
      triggerCommentAt: COMMENT_AT,
      triggerKey: trigger.triggerKey(comment),
      onceKey: trigger.onceKey(comment, automation.id),
      cursor: 0,
      cursorSeq: 0,
      status: 'active',
      createdAt: T_ROUTE,
    });
  });

  it('without an alias the contact is `from.id` and a top-level comment has no parent', async () => {
    await addAutomation('Pricing', definition('reference-flow'));

    expect(await route(await storeComment())).toBe('started');

    const run = await firstRun();
    expect(run.contactIgsid).toBe(FROM);
    expect(run.triggerAuthorId).toBe(FROM);
    expect(run.triggerParentCommentId).toBeNull();
  });

  it("a started run's first execute_step job has key `step:<run_id>:0`", async () => {
    await addAutomation('Pricing', definition('reference-flow'));
    const event = await storeComment();
    clock.set(T_ROUTE);

    expect(await route(event)).toBe('started');

    const run = await firstRun();
    expect(await stepJobs()).toEqual([
      {
        dedupe_key: `step:${run.id}:0`,
        account_id: ACCT,
        run_at: T_ROUTE,
        payload: {
          envelope: { runId: run.id, accountId: ACCT },
          body: { runId: run.id, cursorSeq: 0 },
        },
      },
    ]);
  });

  it('leaves `routing_outcome` unset: the dispatcher marks the row', async () => {
    await addAutomation('Pricing', definition('reference-flow'));
    const event = await storeComment();

    expect(await route(event)).toBe('started');

    const row = required(await inTx((tx) => getInboxEvent(tx, event.id)), 'the inbox row');
    expect(row.routingOutcome).toBeNull();
    expect(row.routedAt).toBeNull();
  });
});

describe(`${ADR_0005_SELF}`, () => {
  it('a comment carrying `from.self_ig_scoped_id` returns null and starts no run', async () => {
    await addAutomation('Pricing', definition('reference-flow'));
    const event = await storeComment({ selfIgScopedId: ACCT });

    expect(await route(event)).toBeNull();

    expect(await runs()).toEqual([]);
    expect(await stepJobs()).toEqual([]);
  });
});

describe(`${ADR_0005_ECHOES}`, () => {
  const RECIPIENT_KEY: UserKey = { platform: 'instagram', accountId: ACCT, igsid: ECHO_RECIPIENT };

  async function storeEchoRow(event: InboxEventRecord): Promise<void> {
    await inTx((tx) => storeEcho(tx, event));
  }

  async function storeEchoRowLogged(event: InboxEventRecord): Promise<void> {
    const post = new PostCommit();
    await inTx((tx) => storeEcho(tx, event, { log: deps.log, post }));
    post.flush();
  }

  // Replaces the whole fixture message, so a test can drop `text` without deleting a key.
  function echoWebhook(
    message: (fixture: Record<string, unknown>) => Record<string, unknown>,
    withRecipient = true,
  ): unknown {
    const body = readJson('webhooks/echo.json') as EchoWebhook;
    const item = required(body.entry[0]?.messaging[0], 'the fixture echo');
    item.message = message(item.message);
    if (!withRecipient) delete item.recipient;
    return body;
  }

  // What the Instagram app sends for an image: an echo with attachments and no `text`.
  function textlessEcho(): Promise<InboxEventRecord> {
    commentTexts.add(ATTACHMENT_URL);
    return store(
      echoWebhook((m) => ({
        mid: m['mid'],
        is_echo: true,
        attachments: [{ type: 'image', payload: { url: ATTACHMENT_URL } }],
      })),
    );
  }

  function echoRows(): Promise<EchoRow[]> {
    return tdb.sql
      .selectFrom('outbound_echoes')
      .select([
        'mid',
        'account_id',
        'recipient_igsid',
        'text_hash',
        'sent_at',
        'claimed_by_step_execution_id',
      ])
      .execute();
  }

  it('stores one `outbound_echoes` row keyed by the echo `mid`', async () => {
    const event = await store(readJson('webhooks/echo.json'));
    expect(event.eventKind).toBe('echo');

    await storeEchoRow(event);

    expect(await echoRows()).toEqual([
      {
        mid: ECHO_MID,
        account_id: ACCT,
        recipient_igsid: ECHO_RECIPIENT,
        text_hash: textHash(ECHO_TEXT),
        sent_at: ECHO_AT,
        claimed_by_step_execution_id: null,
      },
    ]);
  });

  it('a duplicate `mid` inserts nothing', async () => {
    const event = await store(readJson('webhooks/echo.json'));

    await storeEchoRow(event);
    await storeEchoRow(event);

    expect(await echoRows()).toHaveLength(1);
  });

  it('an echo without `message.text` stores nothing, returns normally and logs one debug line with its ids and no content', async () => {
    const event = await textlessEcho();
    expect(event.eventKind).toBe('echo');

    await storeEchoRowLogged(event);

    expect(await echoRows()).toEqual([]);
    const lines = capture.lines();
    expect(lines).toHaveLength(1);
    const line = required(lines[0], 'the debug line');
    expect(line).toMatchObject({
      level: pino.levels.values['debug'],
      inbox_event_id: event.id,
      account_id: ACCT,
    });
    expect('text' in line).toBe(false);
    expect('attachments' in line).toBe(false);
  });

  it('an echo without `message.text` called without a logger returns normally and inserts no row', async () => {
    const event = await textlessEcho();

    await storeEchoRow(event);

    expect(await echoRows()).toEqual([]);
    expect(capture.lines()).toEqual([]);
  });

  it('an echo whose `message.text` is not a string throws a ZodError and stores nothing', async () => {
    const event = await store(echoWebhook((m) => ({ ...m, text: 42 })));
    expect(event.eventKind).toBe('echo');

    await expect(storeEchoRow(event)).rejects.toBeInstanceOf(ZodError);

    expect(await echoRows()).toEqual([]);
  });

  it('an echo with an empty `message.text` stores one row with the hash of the empty string', async () => {
    const event = await store(echoWebhook((m) => ({ ...m, text: '' })));
    expect(event.eventKind).toBe('echo');

    await storeEchoRow(event);

    expect(await echoRows()).toEqual([
      expect.objectContaining({ mid: ECHO_MID, text_hash: textHash('') }),
    ]);
  });

  it('an echo without `message.text` or `recipient` throws a ZodError and stores nothing', async () => {
    const event = await store(echoWebhook((m) => ({ mid: m['mid'], is_echo: true }), false));
    expect(event.eventKind).toBe('echo');

    await expect(storeEchoRow(event)).rejects.toBeInstanceOf(ZodError);

    expect(await echoRows()).toEqual([]);
  });

  it('touches no wait, contact or `unmatched` row', async () => {
    // An inbound time before the echo's, so a stray greatest() update would show.
    await inTx((tx) =>
      upsertInboundContact(tx, { id: randomUUID(), key: RECIPIENT_KEY, lastInboundAt: COMMENT_AT }),
    );
    // A live run with an open wait for the echo's recipient, so an echo routed to waits would show.
    await addAutomation('Pricing', definition('reference-flow'));
    expect(await route(await storeComment())).toBe('started');
    const run = await firstRun();
    const wait = await inTx((tx) =>
      insertWait(tx, {
        id: randomUUID(),
        runId: run.id,
        stepId: 'ask',
        key: RECIPIENT_KEY,
        promptKind: 'dm',
        status: 'open',
        now: clock.now(),
      }),
    );
    const contactsBefore = await tdb.sql.selectFrom('contacts').selectAll().execute();
    const event = await store(readJson('webhooks/echo.json'));

    await storeEchoRow(event);

    expect(await inTx((tx) => getWait(tx, wait.id))).toEqual(wait);
    expect(
      await tdb.sql
        .selectFrom('jobs')
        .select('kind')
        .where('kind', 'in', ['send_prompt', 'wait_timeout', 'reroute_unmatched'])
        .execute(),
    ).toEqual([]);
    expect(await runs()).toEqual([run]);
    expect(await inTx((tx) => getLastInboundAt(tx, RECIPIENT_KEY))).toEqual(COMMENT_AT);
    expect(await tdb.sql.selectFrom('contacts').selectAll().execute()).toEqual(contactsBefore);
    const row = required(await inTx((tx) => getInboxEvent(tx, event.id)), 'the echo row');
    expect(row.routingOutcome).toBeNull();
    expect(
      await tdb.sql
        .selectFrom('inbox_events')
        .select('id')
        .where('routing_outcome', '=', 'unmatched')
        .execute(),
    ).toEqual([]);
  });
});
