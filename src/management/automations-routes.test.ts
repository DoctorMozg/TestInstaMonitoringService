import { randomUUID } from 'node:crypto';
import { Writable } from 'node:stream';
import Fastify, { type FastifyInstance, type LightMyRequestResponse } from 'fastify';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { parseStoredDefinition } from '#automations/definition';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import type { BucketConfig } from '#db/accounts';
import { withTx } from '#db/connection';
import type { DisabledMode, RunEndReason, RunStatus } from '#db/enums';
import { cancelKey } from '#jobs/kinds';
import { metrics } from '#shared/metrics';
import { signToken } from './auth.ts';
import { createAutomationRoutes } from './automations-routes.ts';
import { disableAutomationWithMode } from './disable.ts';
import { managementPlugin } from './plugin.ts';

const ADR_0008_ROW_13_CREATE =
  'ADR-0008 row 13: "`POST /automations` (`{name, priority?, definition}`; creates and publishes v1, upserts `accounts`, returns ADR-0003\'s overlap warnings)"';
const ADR_0003_OVERLAP =
  'ADR-0003: "Publish compares the new definition with the account\'s other enabled automations and shows an overlap warning" ... "It does not reject"';
const ADR_0003_REPARSE = 'ADR-0003: "A failed re-parse is a deploy race, not bad data"';
const ADR_0003_FAILING_STEP =
  'ADR-0003: "A rejected definition returns the failing pass and step id"';
const ADR_0008_ROW_13_PUBLISH =
  'ADR-0008 row 13: "`POST /automations/:id/versions` (publish a new definition); `GET /automations/:id/versions` and `GET /automations/:id/versions/:version`"';
const ADR_0008_ROW_6_NAME =
  'ADR-0008 row 6: "`automations.name text NOT NULL` (1 to 100 characters after trim, Zod-checked at the API, not unique)"';
const ADR_0008_ROW_13_PATCH = 'ADR-0008 row 13: "`PATCH /automations/:id` (`name`, `priority`)"';
const ADR_0008_ROW_13_ACCOUNT =
  'ADR-0008 follow-on, row 13: "cross-account 404"; row 13: "A resource of another account answers 404"';
const ADR_0008_ROW_13_KEYSET =
  'ADR-0008 follow-on, row 13: "keyset pages stable under inserts"; row 13: "Pages are keyset on `(created_at, id)` descending"';
const ADR_0003_DISABLE_CANCEL =
  'ADR-0003: "Mode "stop and cancel in-flight": additionally enqueues `cancel_runs` (ADR-0001 key `cancel:<automation_version_id>:<request_id>`," ... "one per version with live runs)"';
const ADR_0003_DISABLE_STOP =
  'ADR-0003: "Mode "stop new runs" (default)" ... "Runs already started, including ones with queued" ... "finish on their pinned version"';
const ADR_0008_ROW_13_ENABLE = 'ADR-0008 row 13: "`POST /automations/:id/enable`"';
const NO_DELETE = 'design: "no delete, because runs pin versions and disable is the off switch"';
const ADR_0008_ROW_4_UPSERT =
  'ADR-0008 row 4: "The management API\'s first-publish upsert is `INSERT ... ON CONFLICT (platform, account_id) DO NOTHING`, so a publish never resets buckets or pause state"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const MINUTE_MS = 60_000;
const HOUR_MS = 3_600_000;
const TOKEN_TTL_MS = 5 * MINUTE_MS;
const ACCT_A = 'acct-a';
const ACCT_B = 'acct-b';
const SECRET = 'current-secret-0123456789abcdef';
const PINO_ERROR_LEVEL = 50;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const BUCKETS: BucketConfig = {
  prCapacity: 20,
  prRefillPerHour: 700,
  sendCapacity: 10,
  sendRefillPerSecond: 2,
};

const ACK = { id: 'ack', type: 'reply_comment', text: 'Sent you a DM!' };
const ASK = {
  id: 'ask',
  type: 'collect_input',
  prompt: "What's your email?",
  validator: 'email',
  saveAs: 'email',
  retryMessage: "That doesn't look like an email, try again?",
  maxRetries: 2,
  timeout: '24h',
  onInvalidExhausted: 'end',
  onTimeout: 'end',
};
const LINK = {
  id: 'link',
  type: 'send_message',
  text: 'Here you go: https://example.com ({{email}})',
};

function definitionFor(keyword: string, steps: unknown[] = [ACK, ASK, LINK]): unknown {
  return {
    schemaVersion: 1,
    trigger: { type: 'comment.keyword', posts: 'all', keywords: [keyword], match: 'word' },
    steps,
  };
}

const PRICING = definitionFor('pricing');
const DEMO = definitionFor('demo');
const UNKNOWN_STEP_TYPE = definitionFor('pricing', [
  ACK,
  { id: 'x', type: 'send_email', text: 'hi' },
]);
// A field the current strict parser does not know, as a newer deploy could have stored before a rollback.
const BROKEN_PRICING = { ...(PRICING as Record<string, unknown>), addedLater: true };
const SECOND_DM_BEFORE_ANSWER = definitionFor('pricing', [
  ACK,
  { id: 'hello', type: 'send_message', text: 'Hi!' },
  { id: 'again', type: 'send_message', text: 'One more thing' },
]);

type AutomationJson = {
  id: string;
  accountId: string;
  name: string;
  currentVersionId: string;
  priority: number;
  createdAt: string;
  disabledMode: string | null;
};
type VersionJson = {
  id: string;
  automationId: string;
  version: number;
  definition: unknown;
  createdAt: string;
};
type DisableJson = { requestId: string | null };
type Warning = { automationId: string; name: string; keyword: string };
type CreateJson = { automation: AutomationJson; version: number; warnings: Warning[] };
type PublishJson = { version: number; warnings: Warning[] };
type ListJson = { items: AutomationJson[]; nextCursor: string | null };
type ErrorJson = { error: { code: string; message: string; details?: unknown } };
type Method = 'GET' | 'POST' | 'PATCH' | 'DELETE';
type Body = Record<string, unknown>;

// Each status paired with an end_reason that runs_status_end_reason_check accepts.
const END_REASON_BY_STATUS: Record<RunStatus, RunEndReason | null> = {
  active: null,
  ended: 'completed',
  failed: 'send_failed',
  cancelled: 'cancelled',
};

const clock = new FakeClock(T0);
const logLines: string[] = [];
let tdb: TestDatabase;
let app: FastifyInstance;

beforeAll(async () => {
  tdb = await startTestDatabase();
  const sink = new Writable({
    write(chunk: Buffer, _encoding, callback) {
      logLines.push(chunk.toString('utf8'));
      callback();
    },
  });
  app = Fastify({ logger: { level: 'error', stream: sink } });
  await app.register(managementPlugin, {
    routes: [
      createAutomationRoutes({
        db: tdb.db,
        clock,
        log: pino({ level: 'error' }, sink),
        buckets: BUCKETS,
      }),
    ],
    secrets: [SECRET],
    clock,
  });
  await app.ready();
});

afterAll(async () => {
  // Either is unassigned when beforeAll failed; the container stops even if close throws.
  try {
    await (app as FastifyInstance | undefined)?.close();
  } finally {
    await (tdb as TestDatabase | undefined)?.stop();
  }
});

beforeEach(async () => {
  await tdb.reset();
  clock.set(T0);
  logLines.length = 0;
});

function call(
  method: Method,
  url: string,
  opts: { account?: string; body?: Body } = {},
): Promise<LightMyRequestResponse> {
  const token = signToken(
    {
      accountId: opts.account ?? ACCT_A,
      expiresAt: new Date(clock.now().getTime() + TOKEN_TTL_MS),
    },
    SECRET,
  );
  return app.inject({
    method,
    url,
    headers: { authorization: `Bearer ${token}` },
    ...(opts.body === undefined ? {} : { payload: opts.body }),
  });
}

function jsonOf<T>(res: LightMyRequestResponse, status: number): T {
  // The body rides along so a wrong status shows the error envelope that came back.
  expect({ status: res.statusCode, body: res.body }).toMatchObject({ status });
  return res.json();
}

function required<T>(value: T | null | undefined, what: string): T {
  if (value === null || value === undefined)
    throw new Error(`expected ${what}, got ${String(value)}`);
  return value;
}

async function create(
  name: string,
  definition: unknown,
  opts: { account?: string; priority?: number } = {},
): Promise<CreateJson> {
  const body = {
    name,
    definition,
    ...(opts.priority === undefined ? {} : { priority: opts.priority }),
  };
  return jsonOf<CreateJson>(
    await call('POST', '/v1/automations', {
      ...(opts.account === undefined ? {} : { account: opts.account }),
      body,
    }),
    201,
  );
}

async function publish(automationId: string, definition: unknown): Promise<PublishJson> {
  return jsonOf<PublishJson>(
    await call('POST', `/v1/automations/${automationId}/versions`, { body: { definition } }),
    201,
  );
}

async function disable(automationId: string, mode: DisabledMode): Promise<DisableJson> {
  return jsonOf<DisableJson>(
    await call('POST', `/v1/automations/${automationId}/disable`, { body: { mode } }),
    200,
  );
}

async function versionsOf(automationId: string): Promise<VersionJson[]> {
  return jsonOf<{ items: VersionJson[] }>(
    await call('GET', `/v1/automations/${automationId}/versions`),
    200,
  ).items;
}

async function getAutomationJson(automationId: string): Promise<AutomationJson> {
  return jsonOf<AutomationJson>(await call('GET', `/v1/automations/${automationId}`), 200);
}

async function insertRun(
  automationId: string,
  versionId: string,
  status: RunStatus,
): Promise<void> {
  const id = randomUUID();
  await tdb.sql
    .insertInto('runs')
    .values({
      id,
      automation_id: automationId,
      automation_version_id: versionId,
      platform: 'instagram',
      account_id: ACCT_A,
      trigger_comment_id: `c-${id}`,
      post_id: 'p-1',
      contact_igsid: 'u-1',
      trigger_author_id: 'u-1',
      trigger_comment_at: T0,
      trigger_key: `ig:comment:${id}`,
      cursor: 0,
      cursor_seq: 0,
      version: 0,
      status,
      end_reason: END_REASON_BY_STATUS[status],
      ended_at: status === 'active' ? null : T0,
      created_at: T0,
    })
    .execute();
}

// Sorted in JS so the expected order never depends on the database collation.
function byDedupeKey(x: { dedupe_key: string }, y: { dedupe_key: string }): number {
  return x.dedupe_key < y.dedupe_key ? -1 : 1;
}

function jobRows() {
  return tdb.sql.selectFrom('jobs').selectAll().orderBy('dedupe_key').execute();
}

function automationRows() {
  return tdb.sql.selectFrom('automations').selectAll().orderBy('id').execute();
}

function errorLogs(): Array<Record<string, unknown>> {
  return logLines
    .map((line) => JSON.parse(line) as Record<string, unknown>)
    .filter((entry) => entry['level'] === PINO_ERROR_LEVEL);
}

function accountRowsOf(accountId: string) {
  return tdb.sql.selectFrom('accounts').selectAll().where('account_id', '=', accountId).execute();
}

describe(`${ADR_0008_ROW_13_CREATE}`, () => {
  it('does not log message text from a failed database insert', async () => {
    const marker = 'private_customer_message_marker';
    const definition = definitionFor('pricing', [{ ...ACK, text: `${marker}\u0000` }, ASK, LINK]);

    const res = await call('POST', '/v1/automations', {
      body: { name: 'Pricing', definition },
    });

    expect(res.statusCode).toBe(500);
    expect(res.body).not.toContain(marker);
    const errors = errorLogs();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ msg: 'management request failed', error_class: 'error' });
    expect(errors[0]?.['reqId']).toEqual(expect.any(String));
    expect(logLines.join('')).not.toContain(marker);
  });

  it('create answers 201 with the automation, version 1 and no warnings', async () => {
    const created = await create('Pricing', PRICING);

    expect(created.version).toBe(1);
    expect(created.warnings).toEqual([]);
    expect(created.automation).toMatchObject({
      accountId: ACCT_A,
      name: 'Pricing',
      priority: 0,
      disabledMode: null,
      createdAt: T0.toISOString(),
    });
    expect(created.automation.id).toMatch(UUID_RE);
    expect(await getAutomationJson(created.automation.id)).toEqual(created.automation);
  });

  it('version 1 stores the validated definition and is the current version', async () => {
    const { automation } = await create('Pricing', PRICING);

    const v1 = jsonOf<VersionJson>(
      await call('GET', `/v1/automations/${automation.id}/versions/1`),
      200,
    );
    expect(v1).toMatchObject({ automationId: automation.id, version: 1, definition: PRICING });
    expect(automation.currentVersionId).toBe(v1.id);
  });

  it('create keeps a given priority', async () => {
    const { automation } = await create('Pricing', PRICING, { priority: 5 });

    expect(automation.priority).toBe(5);
  });

  it.each([
    ['a missing name', { definition: PRICING }],
    ['a missing definition', { name: 'Pricing' }],
    ['a non-integer priority', { name: 'Pricing', priority: 'high', definition: PRICING }],
  ])('a body with %s answers 400 invalid_request and writes nothing', async (_label, body) => {
    const res = await call('POST', '/v1/automations', { body });

    expect(jsonOf<ErrorJson>(res, 400).error.code).toBe('invalid_request');
    expect(await automationRows()).toEqual([]);
    expect(await accountRowsOf(ACCT_A)).toEqual([]);
  });
});

describe(`${ADR_0003_FAILING_STEP}`, () => {
  it('a shape failure answers 422 invalid_definition with pass, stepId and message in details', async () => {
    const res = await call('POST', '/v1/automations', {
      body: { name: 'Pricing', definition: UNKNOWN_STEP_TYPE },
    });

    const { error } = jsonOf<ErrorJson>(res, 422);
    expect(error.code).toBe('invalid_definition');
    const { message, ...rest } = error.details as Body;
    expect(rest).toEqual({ pass: 'shape', stepId: 'x' });
    expect(typeof message).toBe('string');
    expect(message).toMatch(/\S/);
  });

  it('a semantic failure answers 422 with the semantic pass and the failing step id', async () => {
    const res = await call('POST', '/v1/automations', {
      body: { name: 'Pricing', definition: SECOND_DM_BEFORE_ANSWER },
    });

    const { error } = jsonOf<ErrorJson>(res, 422);
    expect(error.code).toBe('invalid_definition');
    const { message, ...rest } = error.details as Body;
    expect(rest).toEqual({ pass: 'semantic', stepId: 'again' });
    expect(typeof message).toBe('string');
    expect(message).toMatch(/\S/);
  });

  it('a rejected definition writes no automation and no accounts row', async () => {
    await call('POST', '/v1/automations', {
      body: { name: 'Pricing', definition: UNKNOWN_STEP_TYPE },
    });

    expect(await automationRows()).toEqual([]);
    expect(await accountRowsOf(ACCT_A)).toEqual([]);
  });

  it('a rejected publish answers 422 and adds no version', async () => {
    const { automation } = await create('Pricing', PRICING);

    const res = await call('POST', `/v1/automations/${automation.id}/versions`, {
      body: { definition: SECOND_DM_BEFORE_ANSWER },
    });

    const { error } = jsonOf<ErrorJson>(res, 422);
    expect(error).toMatchObject({
      code: 'invalid_definition',
      details: { pass: 'semantic', stepId: 'again' },
    });
    expect(await versionsOf(automation.id)).toHaveLength(1);
  });
});

describe(`${ADR_0003_OVERLAP}`, () => {
  it('a create with the same keyword as an enabled automation is created with a warning', async () => {
    const first = await create('Pricing A', PRICING);

    const second = await create('Pricing B', PRICING);

    expect(second.version).toBe(1);
    expect(second.warnings).toEqual([
      { automationId: first.automation.id, name: 'Pricing A', keyword: 'pricing' },
    ]);
  });

  it('disabled automations and other accounts give no warning', async () => {
    await create('Other account', PRICING, { account: ACCT_B });
    const disabled = await create('Disabled', PRICING);
    await disable(disabled.automation.id, 'stop_new_runs');

    const created = await create('Pricing', PRICING);

    expect(created.warnings).toEqual([]);
  });

  it('a publish warns about other automations but not about its own current version', async () => {
    const pricing = await create('Pricing', PRICING);
    const demo = await create('Demo', DEMO);

    const republished = await publish(pricing.automation.id, PRICING);
    const moved = await publish(demo.automation.id, PRICING);

    expect(republished.warnings).toEqual([]);
    expect(moved.warnings).toEqual([
      { automationId: pricing.automation.id, name: 'Pricing', keyword: 'pricing' },
    ]);
  });
});

describe(`${ADR_0003_OVERLAP}; ${ADR_0003_REPARSE}`, () => {
  async function breakStoredDefinition(versionId: string): Promise<void> {
    await tdb.sql
      .updateTable('automation_versions')
      .set({ definition: BROKEN_PRICING })
      .where('id', '=', versionId)
      .execute();
  }

  // Two enabled automations on the pricing keyword; the first one's stored definition no longer parses.
  async function seedBrokenAndValid(): Promise<{ broken: CreateJson; valid: CreateJson }> {
    const broken = await create('Broken', PRICING);
    const valid = await create('Valid', PRICING);
    await breakStoredDefinition(broken.automation.currentVersionId);
    // Guards against the seed silently parsing once the schema accepts the extra field.
    expect(parseStoredDefinition(BROKEN_PRICING).ok).toBe(false);
    logLines.length = 0;
    return { broken, valid };
  }

  it('a create still answers 201 with warnings for the parsable automations when another enabled automation does not parse', async () => {
    const { valid } = await seedBrokenAndValid();

    const created = await create('New', PRICING);

    expect(created.version).toBe(1);
    expect(created.warnings).toEqual([
      { automationId: valid.automation.id, name: 'Valid', keyword: 'pricing' },
    ]);
    expect(await automationRows()).toHaveLength(3);
  });

  it('the skipped automation is logged at error with its automation id and the parse error', async () => {
    const { broken, valid } = await seedBrokenAndValid();

    await create('New', PRICING);

    const errors = errorLogs();
    expect(errors).toHaveLength(1);
    const entry = required(errors[0], 'an error log entry');
    expect(entry).toMatchObject({
      level: PINO_ERROR_LEVEL,
      account_id: ACCT_A,
      automation_id: broken.automation.id,
    });
    expect(typeof entry['parse_error']).toBe('string');
    expect(String(entry['parse_error'])).toMatch(/\S/);
    expect(errors.some((entry) => entry['automation_id'] === valid.automation.id)).toBe(false);
  });

  it('a publish still answers 201 with warnings for the parsable automations', async () => {
    const demo = await create('Demo', DEMO);
    const { broken, valid } = await seedBrokenAndValid();

    const published = await publish(demo.automation.id, PRICING);

    expect(published).toEqual({
      version: 2,
      warnings: [{ automationId: valid.automation.id, name: 'Valid', keyword: 'pricing' }],
    });
    const errors = errorLogs();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ automation_id: broken.automation.id });
    expect(await versionsOf(demo.automation.id)).toHaveLength(2);
  });

  // The registry is process-global and never reset between tests, so callers compare deltas.
  async function reparseFailures(): Promise<number> {
    return (await metrics.definitionReparseFailuresTotal.get()).values[0]?.value ?? 0;
  }

  it('a create that skips one automation that does not parse counts one definition_reparse_failures_total', async () => {
    await seedBrokenAndValid();
    const before = await reparseFailures();

    await create('New', PRICING);

    expect((await reparseFailures()) - before).toBe(1);
  });

  it('a publish that skips one automation that does not parse counts one definition_reparse_failures_total', async () => {
    const demo = await create('Demo', DEMO);
    await seedBrokenAndValid();
    const before = await reparseFailures();

    await publish(demo.automation.id, PRICING);

    expect((await reparseFailures()) - before).toBe(1);
  });

  it('two automations that do not parse are each logged at error and counted, and the parsable one still warns', async () => {
    const otherBroken = await create('Broken too', PRICING);
    await breakStoredDefinition(otherBroken.automation.currentVersionId);
    const { broken, valid } = await seedBrokenAndValid();
    const before = await reparseFailures();

    const created = await create('New', PRICING);

    expect(created.warnings).toEqual([
      { automationId: valid.automation.id, name: 'Valid', keyword: 'pricing' },
    ]);
    const loggedIds = errorLogs().map((entry) => entry['automation_id']);
    expect(loggedIds).toHaveLength(2);
    expect(new Set(loggedIds)).toEqual(new Set([broken.automation.id, otherBroken.automation.id]));
    expect((await reparseFailures()) - before).toBe(2);
  });
});

describe(`${ADR_0008_ROW_13_PUBLISH}`, () => {
  it('a second publish answers 201 with version 2 and makes it current', async () => {
    const { automation } = await create('Pricing', PRICING);
    clock.advance(MINUTE_MS);

    const published = await publish(automation.id, DEMO);

    expect(published).toEqual({ version: 2, warnings: [] });
    const versions = await versionsOf(automation.id);
    expect(versions.map((v) => v.version)).toEqual([1, 2]);
    const v2 = jsonOf<VersionJson>(
      await call('GET', `/v1/automations/${automation.id}/versions/2`),
      200,
    );
    expect(v2).toMatchObject({
      version: 2,
      definition: DEMO,
      createdAt: clock.now().toISOString(),
    });
    expect((await getAutomationJson(automation.id)).currentVersionId).toBe(v2.id);
  });

  it('a version that does not exist answers 404', async () => {
    const { automation } = await create('Pricing', PRICING);

    const res = await call('GET', `/v1/automations/${automation.id}/versions/2`);

    expect(jsonOf<ErrorJson>(res, 404).error.code).toBe('not_found');
  });

  it.each([['abc'], ['0'], ['-1']])(
    'a malformed version %s answers 400 invalid_request',
    async (version) => {
      const { automation } = await create('Pricing', PRICING);

      const res = await call('GET', `/v1/automations/${automation.id}/versions/${version}`);

      // Path params are parsed with Zod at the route, so a malformed one is a 400 invalid_request.
      const envelope = jsonOf<ErrorJson>(res, 400);
      expect(envelope).toMatchObject({ error: { code: 'invalid_request' } });
      expect(Object.keys(envelope)).toEqual(['error']);
      expect(typeof envelope.error.message).toBe('string');
    },
  );
});

describe(`${ADR_0008_ROW_13_PATCH}`, () => {
  it('PATCH changes name and priority and publishes no version', async () => {
    const { automation } = await create('Pricing', PRICING);

    const patched = jsonOf<AutomationJson>(
      await call('PATCH', `/v1/automations/${automation.id}`, {
        body: { name: 'Renamed', priority: 7 },
      }),
      200,
    );

    expect(patched).toEqual({ ...automation, name: 'Renamed', priority: 7 });
    expect(await getAutomationJson(automation.id)).toEqual(patched);
    expect(await versionsOf(automation.id)).toHaveLength(1);
  });

  it.each([
    ['a definition', { name: 'Renamed', definition: DEMO }],
    ['a disabled mode', { disabledMode: 'stop_new_runs' }],
    ['a non-integer priority', { priority: 'high' }],
  ])('PATCH with %s answers 400 invalid_request and changes nothing', async (_label, body) => {
    const { automation } = await create('Pricing', PRICING);

    const res = await call('PATCH', `/v1/automations/${automation.id}`, { body });

    expect(jsonOf<ErrorJson>(res, 400).error.code).toBe('invalid_request');
    expect(await getAutomationJson(automation.id)).toEqual(automation);
    expect(await versionsOf(automation.id)).toHaveLength(1);
  });
});

describe(`${ADR_0008_ROW_6_NAME}`, () => {
  const HUNDRED = 'a'.repeat(100);
  const HUNDRED_AND_ONE = 'a'.repeat(101);

  it.each([
    ['exactly 100 characters', HUNDRED],
    ['100 characters with surrounding spaces', `  ${HUNDRED}  `],
  ])('a create with a name of %s is accepted and stored trimmed', async (_label, name) => {
    const { automation } = await create(name, PRICING);

    expect(automation.name).toBe(HUNDRED);
  });

  it('a create with a name of 101 characters answers 400 invalid_request and writes nothing', async () => {
    const res = await call('POST', '/v1/automations', {
      body: { name: HUNDRED_AND_ONE, definition: PRICING },
    });

    const { error } = jsonOf<ErrorJson>(res, 400);
    expect(error.code).toBe('invalid_request');
    // The issue path names the failing field.
    expect(JSON.stringify(error.details)).toContain('"name"');
    expect(await automationRows()).toEqual([]);
    expect(await accountRowsOf(ACCT_A)).toEqual([]);
  });

  it('a rename to exactly 100 characters is accepted', async () => {
    const { automation } = await create('Pricing', PRICING);

    const patched = jsonOf<AutomationJson>(
      await call('PATCH', `/v1/automations/${automation.id}`, { body: { name: HUNDRED } }),
      200,
    );

    expect(patched.name).toBe(HUNDRED);
    expect(await getAutomationJson(automation.id)).toEqual(patched);
  });

  it('a rename to 101 characters answers 400 invalid_request and changes nothing', async () => {
    const { automation } = await create('Pricing', PRICING);

    const res = await call('PATCH', `/v1/automations/${automation.id}`, {
      body: { name: HUNDRED_AND_ONE },
    });

    expect(jsonOf<ErrorJson>(res, 400).error.code).toBe('invalid_request');
    expect(await getAutomationJson(automation.id)).toEqual(automation);
  });

  // Each emoji is two UTF-16 units; a limit on .length would reject 100 of them.
  it('a create with a name of 100 astral-plane characters is accepted', async () => {
    const name = '😀'.repeat(100);

    const { automation } = await create(name, PRICING);

    expect(automation.name).toBe(name);
  });

  it('a create with a name of 101 astral-plane characters answers 400 invalid_request', async () => {
    const res = await call('POST', '/v1/automations', {
      body: { name: '😀'.repeat(101), definition: PRICING },
    });

    expect(jsonOf<ErrorJson>(res, 400).error.code).toBe('invalid_request');
    expect(await automationRows()).toEqual([]);
  });
});

describe(`${ADR_0008_ROW_13_ACCOUNT}`, () => {
  const routes: Array<[Method, string, Body | undefined]> = [
    ['GET', '', undefined],
    ['PATCH', '', { name: 'Taken over' }],
    ['POST', '/versions', { definition: DEMO }],
    ['GET', '/versions', undefined],
    ['GET', '/versions/1', undefined],
    ['POST', '/disable', { mode: 'cancel_in_flight' }],
    ['POST', '/enable', undefined],
  ];

  async function snapshot(): Promise<unknown> {
    return {
      automations: await automationRows(),
      versions: await tdb.sql.selectFrom('automation_versions').selectAll().orderBy('id').execute(),
      jobs: await jobRows(),
    };
  }

  it.each(routes)(
    "%s /v1/automations/:id%s on another account's automation answers 404 and changes nothing",
    async (method, suffix, body) => {
      const { automation } = await create('Pricing', PRICING);
      // A disabled automation with a live run makes a leaked enable or cancel visible.
      await insertRun(automation.id, automation.currentVersionId, 'active');
      await disable(automation.id, 'stop_new_runs');
      const before = await snapshot();

      const res = await call(method, `/v1/automations/${automation.id}${suffix}`, {
        account: ACCT_B,
        ...(body === undefined ? {} : { body }),
      });

      expect(jsonOf<ErrorJson>(res, 404).error.code).toBe('not_found');
      expect(await snapshot()).toEqual(before);
    },
  );

  it('an unknown automation id of the own account answers 404', async () => {
    const res = await call('GET', `/v1/automations/${randomUUID()}`);

    expect(jsonOf<ErrorJson>(res, 404).error.code).toBe('not_found');
  });

  it.each([
    ['GET', '', undefined],
    ['POST', '/disable', { mode: 'stop_new_runs' }],
  ] satisfies Array<[Method, string, Body | undefined]>)(
    '%s /v1/automations/:id%s with an id that is not a uuid answers 400 invalid_request',
    async (method, suffix, body) => {
      const res = await call(
        method,
        `/v1/automations/not-a-uuid${suffix}`,
        body === undefined ? {} : { body },
      );

      const envelope = jsonOf<ErrorJson>(res, 400);
      expect(envelope).toMatchObject({ error: { code: 'invalid_request' } });
      expect(Object.keys(envelope)).toEqual(['error']);
      expect(typeof envelope.error.message).toBe('string');
    },
  );

  it("the list shows none of another account's automations", async () => {
    await create('Other account', PRICING, { account: ACCT_B });

    const list = jsonOf<ListJson>(await call('GET', '/v1/automations'), 200);

    expect(list).toEqual({ items: [], nextCursor: null });
  });
});

describe(`${ADR_0008_ROW_13_KEYSET}`, () => {
  it('pages are stable when automations are created between page reads', async () => {
    const created: AutomationJson[] = [];
    const add = async (name: string, advanceAfter: boolean): Promise<void> => {
      created.push((await create(name, DEMO)).automation);
      if (advanceAfter) clock.advance(MINUTE_MS);
    };
    await add('a', true);
    await add('b', true);
    await add('c', false);
    await add('d', true);
    await add('e', false);
    await create('Other account', DEMO, { account: ACCT_B });

    const expected = created
      .toSorted((x, y) => y.createdAt.localeCompare(x.createdAt) || (y.id < x.id ? -1 : 1))
      .map((a) => a.id);

    const page1 = jsonOf<ListJson>(await call('GET', '/v1/automations?limit=2'), 200);
    expect(page1.items.map((a) => a.id)).toEqual(expected.slice(0, 2));
    expect(typeof page1.nextCursor).toBe('string');

    clock.advance(HOUR_MS);
    await create('newer than all', DEMO);

    const page2 = jsonOf<ListJson>(
      await call(
        'GET',
        `/v1/automations?limit=2&cursor=${encodeURIComponent(required(page1.nextCursor, 'a page 1 cursor'))}`,
      ),
      200,
    );
    expect(page2.items.map((a) => a.id)).toEqual(expected.slice(2, 4));
    const page3 = jsonOf<ListJson>(
      await call(
        'GET',
        `/v1/automations?limit=2&cursor=${encodeURIComponent(required(page2.nextCursor, 'a page 2 cursor'))}`,
      ),
      200,
    );
    expect(page3.items.map((a) => a.id)).toEqual(expected.slice(4));
    expect(page3.nextCursor).toBeNull();
  });

  it('a list without a limit returns every automation of a small account on one page', async () => {
    const a = await create('a', DEMO);
    clock.advance(MINUTE_MS);
    const b = await create('b', DEMO);

    const list = jsonOf<ListJson>(await call('GET', '/v1/automations'), 200);

    expect(list).toEqual({ items: [b.automation, a.automation], nextCursor: null });
  });

  it('a limit above the maximum of 200 answers 400 invalid_request', async () => {
    const res = await call('GET', '/v1/automations?limit=201');

    expect(jsonOf<ErrorJson>(res, 400).error.code).toBe('invalid_request');
  });

  it('a garbage cursor answers 400', async () => {
    const res = await call('GET', '/v1/automations?cursor=garbage');

    expect(typeof jsonOf<ErrorJson>(res, 400).error.code).toBe('string');
  });
});

describe(`${ADR_0003_DISABLE_CANCEL}`, () => {
  it('disable cancel_in_flight with live runs on two versions enqueues two cancel_runs jobs with one requestId', async () => {
    const { automation } = await create('Pricing', PRICING);
    await publish(automation.id, DEMO);
    await publish(automation.id, PRICING);
    const versionIds = (await versionsOf(automation.id)).map((v) => v.id);
    const v1 = required(versionIds[0], 'version 1');
    const v2 = required(versionIds[1], 'version 2');
    const v3 = required(versionIds[2], 'version 3');
    await insertRun(automation.id, v1, 'active');
    await insertRun(automation.id, v2, 'active');
    await insertRun(automation.id, v2, 'ended');
    await insertRun(automation.id, v3, 'cancelled');
    clock.advance(MINUTE_MS);
    const now = clock.now();

    const { requestId } = await disable(automation.id, 'cancel_in_flight');

    expect(requestId).toMatch(UUID_RE);
    const sharedRequestId = required(requestId, 'a requestId');
    const expected = [v1, v2]
      .map((versionId) => ({
        kind: 'cancel_runs',
        dedupe_key: cancelKey(versionId, sharedRequestId),
        account_id: ACCT_A,
        payload: {
          envelope: { accountId: ACCT_A },
          body: {
            automationVersionId: versionId,
            requestedAt: now.toISOString(),
            requestId: sharedRequestId,
          },
        },
      }))
      .toSorted(byDedupeKey);
    const jobs = (await jobRows())
      .map((j) => ({
        kind: j.kind,
        dedupe_key: required(j.dedupe_key, 'a cancel_runs dedupe_key'),
        account_id: j.account_id,
        payload: j.payload,
      }))
      .toSorted(byDedupeKey);
    expect(jobs).toEqual(expected);
    expect((await getAutomationJson(automation.id)).disabledMode).toBe('cancel_in_flight');
  });

  it('an unknown mode answers 400 invalid_request and leaves the automation enabled', async () => {
    const { automation } = await create('Pricing', PRICING);

    const res = await call('POST', `/v1/automations/${automation.id}/disable`, {
      body: { mode: 'delete' },
    });

    expect(jsonOf<ErrorJson>(res, 400).error.code).toBe('invalid_request');
    expect((await getAutomationJson(automation.id)).disabledMode).toBeNull();
  });
});

describe(`${ADR_0003_DISABLE_CANCEL}: disableAutomationWithMode`, () => {
  it('cancel_in_flight uses newId for the requestId and now for requestedAt', async () => {
    const { automation } = await create('Pricing', PRICING);
    const v1 = automation.currentVersionId;
    await insertRun(automation.id, v1, 'active');
    const requestId = randomUUID();
    const now = new Date(T0.getTime() + HOUR_MS);

    const result = await withTx(tdb.db, (tx) =>
      disableAutomationWithMode(tx, {
        accountId: ACCT_A,
        automationId: automation.id,
        mode: 'cancel_in_flight',
        now,
        newId: () => requestId,
      }),
    );

    expect(result).toEqual({ requestId });
    const jobs = await jobRows();
    expect(jobs.map((j) => [j.dedupe_key, j.payload])).toEqual([
      [
        cancelKey(v1, requestId),
        {
          envelope: { accountId: ACCT_A },
          body: { automationVersionId: v1, requestedAt: now.toISOString(), requestId },
        },
      ],
    ]);
  });

  it("another account's automation gives null and enqueues nothing", async () => {
    const { automation } = await create('Pricing', PRICING);
    await insertRun(automation.id, automation.currentVersionId, 'active');

    const result = await withTx(tdb.db, (tx) =>
      disableAutomationWithMode(tx, {
        accountId: ACCT_B,
        automationId: automation.id,
        mode: 'cancel_in_flight',
        now: T0,
        newId: () => randomUUID(),
      }),
    );

    expect(result).toBeNull();
    expect(await jobRows()).toEqual([]);
  });
});

describe(`${ADR_0003_DISABLE_STOP}`, () => {
  it('disable stop_new_runs answers requestId null and enqueues no job', async () => {
    const { automation } = await create('Pricing', PRICING);
    await insertRun(automation.id, automation.currentVersionId, 'active');

    expect(await disable(automation.id, 'stop_new_runs')).toEqual({ requestId: null });
    expect(await jobRows()).toEqual([]);
    expect((await getAutomationJson(automation.id)).disabledMode).toBe('stop_new_runs');
  });
});

describe(`${ADR_0008_ROW_13_ENABLE}`, () => {
  it('enable clears the disabled mode and the automation counts for overlap again', async () => {
    const { automation } = await create('Pricing', PRICING);
    await disable(automation.id, 'cancel_in_flight');

    const res = await call('POST', `/v1/automations/${automation.id}/enable`);

    expect({ status: res.statusCode, body: res.body }).toMatchObject({ status: 200 });
    expect((await getAutomationJson(automation.id)).disabledMode).toBeNull();
    const second = await create('Pricing again', PRICING);
    expect(second.warnings).toEqual([
      { automationId: automation.id, name: 'Pricing', keyword: 'pricing' },
    ]);
  });
});

describe(`${NO_DELETE}`, () => {
  it('DELETE /v1/automations/:id answers 404 and the automation still exists', async () => {
    const { automation } = await create('Pricing', PRICING);

    const res = await call('DELETE', `/v1/automations/${automation.id}`);

    expect({ status: res.statusCode, body: res.body }).toMatchObject({ status: 404 });
    expect(await getAutomationJson(automation.id)).toEqual(automation);
    expect(await versionsOf(automation.id)).toHaveLength(1);
  });
});

describe(`${ADR_0008_ROW_4_UPSERT}`, () => {
  it("the first create inserts the account's row active with full buckets", async () => {
    await create('Pricing', PRICING);

    const rows = await accountRowsOf(ACCT_A);
    expect(rows).toHaveLength(1);
    const row = rows[0];
    expect(row).toMatchObject({
      platform: 'instagram',
      send_state: 'active',
      sends_paused_until: null,
      pr_refilled_at: T0,
      send_refilled_at: T0,
      rate_until: null,
      paused_reason: null,
    });
    expect(row?.id).toMatch(UUID_RE);
    expect(Number(row?.pr_tokens)).toBe(BUCKETS.prCapacity);
    expect(Number(row?.send_tokens)).toBe(BUCKETS.sendCapacity);
    expect(Number(row?.rate_factor)).toBe(1);
  });

  it('a later create leaves the row unchanged, pause state and buckets included', async () => {
    await create('Pricing', PRICING);
    await tdb.sql
      .updateTable('accounts')
      .set({
        send_state: 'paused_abuse',
        paused_reason: 'abuse',
        pr_tokens: 3,
        send_tokens: 1,
        sends_paused_until: new Date(T0.getTime() + HOUR_MS),
      })
      .where('account_id', '=', ACCT_A)
      .execute();
    const before = await accountRowsOf(ACCT_A);
    clock.advance(HOUR_MS);

    await create('Demo', DEMO);

    expect(await accountRowsOf(ACCT_A)).toEqual(before);
  });
});
