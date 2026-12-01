import { randomUUID } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { sql, type Insertable } from 'kysely';
import pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { checkTypes, diffTypes, generateTypes } from '../../scripts/db-types.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import {
  createDb,
  destroyDb,
  isSerializationFailure,
  pgErrorCode,
  sqlOf,
  withTx,
  type Db,
  type Tx,
} from './connection.ts';
import {
  CHANNELS,
  DISABLED_MODES,
  EVENT_KINDS,
  EXTERNAL_ID_KINDS,
  JOB_KIND_VALUES,
  JOB_STATUSES,
  PLATFORMS,
  PROMPT_KINDS,
  ROUTING_OUTCOMES,
  RUN_END_REASONS,
  RUN_STATUS_REASONS,
  RUN_STATUSES,
  SEND_STATES,
  STEP_ERROR_CLASSES,
  STEP_EXECUTION_STATUSES,
  WAIT_END_REASONS,
  WAIT_STATUSES,
  type RunEndReason,
  type RunStatus,
} from './enums.ts';
import { migrateToLatest } from './migrator.ts';
import { createAutomation } from './automations.ts';
import { clearCancellationIntent } from './cancellation-intents.ts';
import type { DB } from './types.ts';

const ADR_0006_ENUMS =
  'ADR-0006 data access: "a Testcontainers test compares each array with its CHECK constraint"';
const ADR_0008_ROW_4 =
  "ADR-0008 row 4: \"The `'*'` row has `platform = 'instagram'`\" ... \"`CHECK (platform = 'instagram')` on `accounts` makes that premise fail loudly\"";
const ADR_0008_ROW_1 =
  'ADR-0008 row 1: "One table `CHECK` pairs each status with its allowed reasons"';
const ADR_0008_ROW_3 =
  'ADR-0008 row 3: "A `CHECK` keeps `ended_at IS NULL` exactly when `status = \'active\'`"';
const ADR_0001_SEND_KIND =
  'ADR-0001 Confirmation: "Enqueue of a send kind with null `account_id` is rejected."';
const ADR_0006_CODEGEN =
  'ADR-0006 Confirmation: "`pnpm db:types:check` fails when a migration changes without regenerating `src/db/types.ts`; the codegen output excludes `kysely_migration` and `kysely_migration_lock`"';
const ADR_0006_MIGRATIONS =
  'ADR-0006 data access: "Migrations are plain `.sql` files in `migrations/`, run by a small custom Kysely `MigrationProvider`"';
const ADR_0001_ISOLATION =
  'ADR-0001: "CAS updates assume READ COMMITTED ... A serialization failure (SQLSTATE 40001) is treated as a lost CAS"';
const ADR_0006_TIMEOUT =
  'ADR-0006: "`SET LOCAL statement_timeout`" ... "fails with SQLSTATE 57014"';

const T0 = new Date('2026-01-01T00:00:00.000Z');
const T1 = new Date('2026-01-01T00:05:00.000Z');
const EPOCH = new Date('1970-01-01T00:00:00.000Z');
const STAR_ID = '00000000-0000-0000-0000-000000000000';
const TYPES_FILE = fileURLToPath(new URL('./types.ts', import.meta.url));

const ENUM_CHECKS: [string, readonly string[]][] = [
  ['accounts_platform_check', PLATFORMS],
  ['accounts_send_state_check', SEND_STATES],
  ['automations_disabled_mode_check', DISABLED_MODES],
  ['inbox_events_event_kind_check', EVENT_KINDS],
  ['inbox_events_routing_outcome_check', ROUTING_OUTCOMES],
  ['runs_status_check', RUN_STATUSES],
  ['runs_end_reason_check', RUN_END_REASONS],
  ['step_executions_channel_check', CHANNELS],
  ['step_executions_status_check', STEP_EXECUTION_STATUSES],
  ['step_executions_external_id_kind_check', EXTERNAL_ID_KINDS],
  ['step_executions_error_class_check', STEP_ERROR_CLASSES],
  ['waits_prompt_kind_check', PROMPT_KINDS],
  ['waits_status_check', WAIT_STATUSES],
  ['waits_end_reason_check', WAIT_END_REASONS],
  ['jobs_kind_check', JOB_KIND_VALUES],
  ['jobs_status_check', JOB_STATUSES],
];
// ADR-0008 row 1 pairing table (design doc 0001 runs.end_reason row), copied here
// rather than imported from enums.ts so the matrix has an independent oracle.
const ADR_TERMINAL_REASONS = {
  ended: [
    'completed',
    'timed_out',
    'invalid_exhausted',
    'queue_full',
    'window_guard',
    'policy_migration',
  ],
  failed: ['send_failed', 'window_closed'],
  cancelled: ['cancelled'],
} satisfies Record<Exclude<RunStatus, 'active'>, readonly RunEndReason[]>;
const ADR_ALLOWED_REASONS: Record<RunStatus, readonly (RunEndReason | null)[]> = {
  active: [null],
  ...ADR_TERMINAL_REASONS,
};
const BEHAVIOR_CHECKS = [
  'cancellation_intents_request_id_check',
  'runs_status_end_reason_check',
  'runs_ended_at_check',
  'jobs_send_kind_account_check',
  'step_outcomes_cursor_seq_check',
  'step_outcomes_reason_check',
  'step_outcomes_send_key_check',
  'step_outcomes_status_check',
  'step_outcomes_step_id_check',
];

let tdb: TestDatabase;
const scratchHandles: Db[] = [];

beforeAll(async () => {
  tdb = await startTestDatabase();
});

afterAll(async () => {
  const destroyed = await Promise.allSettled(scratchHandles.map((db) => destroyDb(db)));
  // tdb is unassigned when beforeAll failed.
  await (tdb as TestDatabase | undefined)?.stop();
  const failure = destroyed.find((r): r is PromiseRejectedResult => r.status === 'rejected');
  if (failure) throw failure.reason;
});

function resetBeforeEach(): void {
  beforeEach(async () => {
    await tdb.reset();
  });
}

// A separate database on the shared container, for tests that change schema or migration state.
async function scratchDb(name: string): Promise<{ url: string; db: Db }> {
  await sql`CREATE DATABASE ${sql.id(name)}`.execute(tdb.sql);
  const url = new URL(tdb.url);
  url.pathname = `/${name}`;
  const db = createDb(new pg.Pool({ connectionString: url.href }));
  scratchHandles.push(db);
  return { url: url.href, db };
}

async function rejectionOf(p: Promise<unknown>): Promise<unknown> {
  try {
    await p;
  } catch (err) {
    return err;
  }
  throw new Error('expected the promise to reject, but it resolved');
}

// 'accepted', or '<SQLSTATE> <constraint>', so one toBe names the constraint that fired.
async function outcome(p: Promise<unknown>): Promise<string> {
  try {
    await p;
    return 'accepted';
  } catch (err) {
    const constraint =
      typeof err === 'object' && err !== null && 'constraint' in err ? err.constraint : undefined;
    const suffix = typeof constraint === 'string' ? ` ${constraint}` : '';
    return `${pgErrorCode(err) ?? String(err)}${suffix}`;
  }
}

function asError(value: unknown): Error {
  if (value instanceof Error) return value;
  throw new TypeError(`expected an Error, got ${String(value)}`);
}

async function setting(h: Db | Tx, name: string): Promise<string | undefined> {
  const { rows } = await sql<{
    value: string;
  }>`SELECT current_setting(${name}) AS value`.execute(sqlOf(h));
  return rows[0]?.value;
}

function literals(checkDef: string): string[] {
  return [...checkDef.matchAll(/'((?:[^']|'')*)'/g)].map((m) => (m[1] ?? '').replaceAll("''", "'"));
}

function pairAllowed(status: RunStatus, reason: RunEndReason | null): boolean {
  return ADR_ALLOWED_REASONS[status].includes(reason);
}

type Automation = { automationId: string; versionId: string };
type RunInsert = Insertable<DB['runs']>;
type JobInsert = Insertable<DB['jobs']>;

// The automation goes in before its version; the deferred FK allows that order.
async function insertAutomation(): Promise<Automation> {
  const automationId = randomUUID();
  const versionId = randomUUID();
  await tdb.sql.transaction().execute(async (trx) => {
    await trx
      .insertInto('automations')
      .values({
        id: automationId,
        account_id: 'acc-1',
        name: 'a',
        current_version_id: versionId,
        created_at: T0,
      })
      .execute();
    await trx
      .insertInto('automation_versions')
      .values({
        id: versionId,
        automation_id: automationId,
        version: 1,
        definition: {},
        created_at: T0,
      })
      .execute();
  });
  return { automationId, versionId };
}

function runRow(a: Automation, overrides: Partial<RunInsert> = {}): RunInsert {
  const id = randomUUID();
  return {
    id,
    automation_id: a.automationId,
    automation_version_id: a.versionId,
    platform: 'instagram',
    account_id: 'acc-1',
    trigger_comment_id: `c-${id}`,
    post_id: 'p-1',
    contact_igsid: 'u-1',
    trigger_author_id: 'u-1',
    trigger_comment_at: T0,
    trigger_key: `ig:comment:${id}`,
    cursor: 0,
    cursor_seq: 0,
    version: 0,
    status: 'active',
    end_reason: null,
    ended_at: null,
    created_at: T0,
    ...overrides,
  };
}

function jobRow(overrides: Partial<JobInsert> = {}): JobInsert {
  return {
    id: randomUUID(),
    kind: 'retention_sweep',
    payload: {},
    payload_v: 1,
    account_id: null,
    priority: 0,
    run_at: T0,
    max_attempts: 3,
    status: 'queued',
    created_at: T0,
    ...overrides,
  };
}

function accountRow(platform: string, accountId: string): Insertable<DB['accounts']> {
  return {
    id: randomUUID(),
    platform,
    account_id: accountId,
    send_state: 'active',
    sends_paused_until: null,
    pr_tokens: 0,
    pr_refilled_at: T0,
    send_tokens: 0,
    send_refilled_at: T0,
    rate_factor: 1,
    rate_until: null,
    paused_reason: null,
  };
}

function contactRow(): Insertable<DB['contacts']> {
  return {
    id: randomUUID(),
    platform: 'instagram',
    account_id: 'acc-1',
    igsid: 'u-1',
    last_inbound_at: null,
  };
}

function insertRun(row: RunInsert): Promise<unknown> {
  return tdb.sql.insertInto('runs').values(row).execute();
}

function insertJob(row: JobInsert): Promise<unknown> {
  return tdb.sql.insertInto('jobs').values(row).execute();
}

async function contactIgsids(): Promise<string[]> {
  const rows = await tdb.sql.selectFrom('contacts').select('igsid').execute();
  return rows.map((r) => r.igsid);
}

describe(`${ADR_0006_ENUMS}`, () => {
  it.each(ENUM_CHECKS)('%s equals its enums.ts array', async (conname, values) => {
    const { rows } = await sql<{ def: string }>`
      SELECT pg_get_constraintdef(oid) AS def FROM pg_constraint
      WHERE conname = ${conname} AND contype = 'c' AND connamespace = 'public'::regnamespace
    `.execute(tdb.sql);
    expect(rows.map((r) => literals(r.def))).toEqual([[...values]]);
  });

  it('rejects an empty cancellation request id', async () => {
    expect(
      await outcome(
        sql`INSERT INTO cancellation_intents (automation_version_id, request_id, requested_at, cutoff_seq) VALUES (${randomUUID()}::uuid, '', ${T0}, 0)`.execute(
          tdb.sql,
        ),
      ),
    ).toBe('23514 cancellation_intents_request_id_check');
  });

  it('every CHECK is mapped to an enums array or tested by behavior', async () => {
    const { rows } = await sql<{ conname: string }>`
      SELECT conname FROM pg_constraint
      WHERE contype = 'c' AND connamespace = 'public'::regnamespace
    `.execute(tdb.sql);
    const expected = [...ENUM_CHECKS.map(([name]) => name), ...BEHAVIOR_CHECKS].toSorted();
    expect(rows.map((r) => r.conname).toSorted()).toEqual(expected);
  });
});

describe(`${ADR_0008_ROW_4}`, () => {
  resetBeforeEach();

  it("a fresh database has the '*' row", async () => {
    expect(await tdb.sql.selectFrom('accounts').selectAll().execute()).toEqual([
      {
        id: STAR_ID,
        platform: 'instagram',
        account_id: '*',
        send_state: 'active',
        sends_paused_until: null,
        // pg returns numeric as a string.
        pr_tokens: '0',
        pr_refilled_at: EPOCH,
        send_tokens: '0',
        send_refilled_at: EPOCH,
        rate_factor: '1',
        rate_until: null,
        paused_reason: null,
      },
    ]);
  });

  it("the '*' row coexists with UNIQUE (platform, account_id) and the platform CHECK", async () => {
    const insert = (platform: string, accountId: string) =>
      tdb.sql.insertInto('accounts').values(accountRow(platform, accountId)).execute();

    expect(await outcome(insert('instagram', 'acc-1'))).toBe('accepted');
    expect(await outcome(insert('instagram', '*'))).toBe('23505 accounts_platform_account_id_key');
    expect(await outcome(insert('facebook', 'acc-2'))).toBe('23514 accounts_platform_check');
    const star = await tdb.sql
      .selectFrom('accounts')
      .select(['id', 'platform'])
      .where('account_id', '=', '*')
      .execute();
    expect(star).toEqual([{ id: STAR_ID, platform: 'instagram' }]);
  });
});

describe(`${ADR_0008_ROW_1}`, () => {
  resetBeforeEach();

  it('RUN_STATUS_REASONS equals the ADR-0008 row 1 pairing table', () => {
    expect(RUN_STATUS_REASONS).toEqual(ADR_TERMINAL_REASONS);
  });

  it('the status/end_reason CHECK accepts exactly the ADR-0008 row 1 pairs', async () => {
    const a = await insertAutomation();
    const reasons = [null, ...RUN_END_REASONS];
    const actual: [RunStatus, RunEndReason | null, string][] = [];
    const expected: [RunStatus, RunEndReason | null, string][] = [];
    for (const status of RUN_STATUSES) {
      for (const reason of reasons) {
        const endedAt = status === 'active' ? null : T1;
        const row = runRow(a, { status, end_reason: reason, ended_at: endedAt });
        actual.push([status, reason, await outcome(insertRun(row))]);
        const want = pairAllowed(status, reason)
          ? 'accepted'
          : '23514 runs_status_end_reason_check';
        expected.push([status, reason, want]);
      }
    }
    expect(actual).toEqual(expected);
  });

  it('an update to a disallowed pairing is rejected', async () => {
    const row = runRow(await insertAutomation());
    await insertRun(row);
    const update = (status: RunStatus, reason: RunEndReason) =>
      tdb.sql
        .updateTable('runs')
        .set({ status, end_reason: reason, ended_at: T1 })
        .where('id', '=', row.id)
        .executeTakeFirst();

    expect(await outcome(update('failed', 'completed'))).toBe('23514 runs_status_end_reason_check');
    const result = await update('ended', 'completed');
    expect(result.numUpdatedRows).toBe(1n);
  });

  it('a run whose version belongs to another automation is rejected', async () => {
    const a = await insertAutomation();
    const b = await insertAutomation();
    const mismatched = runRow(a, { automation_version_id: b.versionId });

    expect(await outcome(insertRun(mismatched))).toBe(
      '23503 runs_automation_id_automation_version_id_fkey',
    );
  });
});

describe(`${ADR_0008_ROW_3}`, () => {
  resetBeforeEach();

  it('ended_at set on an active run is rejected, and a terminal run needs it', async () => {
    const a = await insertAutomation();
    const activeEnded = runRow(a, { status: 'active', end_reason: null, ended_at: T1 });
    const endedOpen = runRow(a, { status: 'ended', end_reason: 'completed', ended_at: null });

    expect(await outcome(insertRun(activeEnded))).toBe('23514 runs_ended_at_check');
    expect(await outcome(insertRun(endedOpen))).toBe('23514 runs_ended_at_check');
  });

  it('an update setting ended_at on an active run is rejected', async () => {
    const row = runRow(await insertAutomation());
    await insertRun(row);
    const update = tdb.sql
      .updateTable('runs')
      .set({ ended_at: T1 })
      .where('id', '=', row.id)
      .execute();

    expect(await outcome(update)).toBe('23514 runs_ended_at_check');
  });
});

describe('constant defaults', () => {
  resetBeforeEach();

  it('priority 0, attempts 0, context {}', async () => {
    const a = await insertAutomation();
    const run = runRow(a);
    const job = jobRow();
    await insertRun(run);
    await insertJob(job);

    const automation = await tdb.sql
      .selectFrom('automations')
      .select('priority')
      .where('id', '=', a.automationId)
      .executeTakeFirstOrThrow();
    const runRead = await tdb.sql
      .selectFrom('runs')
      .select('context')
      .where('id', '=', run.id)
      .executeTakeFirstOrThrow();
    const jobRead = await tdb.sql
      .selectFrom('jobs')
      .select('attempts')
      .where('id', '=', job.id)
      .executeTakeFirstOrThrow();
    expect({
      priority: automation.priority,
      context: runRead.context,
      attempts: jobRead.attempts,
    }).toEqual({ priority: 0, context: {}, attempts: 0 });
  });
});

describe(`${ADR_0001_SEND_KIND}`, () => {
  resetBeforeEach();

  it.each(['execute_step', 'send_prompt', 'send_retry_prompt'])(
    '%s with null account_id is rejected',
    async (kind) => {
      expect(await outcome(insertJob(jobRow({ kind, account_id: null })))).toBe(
        '23514 jobs_send_kind_account_check',
      );
    },
  );

  it('non-send kinds may omit account_id; send kinds with one are accepted', async () => {
    const sweep = jobRow({ kind: 'retention_sweep', account_id: null });
    const send = jobRow({ kind: 'execute_step', account_id: 'acc-1' });
    expect(await outcome(insertJob(sweep))).toBe('accepted');
    expect(await outcome(insertJob(send))).toBe('accepted');
  });
});

describe(`${ADR_0006_MIGRATIONS}`, () => {
  it('migrateToLatest applies all migrations on a fresh database and nothing on a second run', async () => {
    const { db } = await scratchDb('migrate_fresh');

    expect(await migrateToLatest(db)).toEqual([
      '0001_init',
      '0002_job_attempt_started',
      '0003_step_outcomes',
      '0004_cancel_intents',
      '0005_run_order',
    ]);
    expect(await migrateToLatest(db)).toEqual([]);
    const history = await sql<{ name: string }>`SELECT name FROM kysely_migration`.execute(
      sqlOf(db),
    );
    expect(history.rows.map((row) => row.name).toSorted()).toEqual([
      '0001_init',
      '0002_job_attempt_started',
      '0003_step_outcomes',
      '0004_cancel_intents',
      '0005_run_order',
    ]);
    const column = await sql<{ default_value: string | null; is_nullable: string }>`
      SELECT column_default AS default_value, is_nullable FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'jobs' AND column_name = 'attempt_started'
    `.execute(sqlOf(db));
    expect(column.rows).toEqual([{ default_value: 'false', is_nullable: 'NO' }]);
    const outcomeTable = await sql<{
      name: string | null;
    }>`SELECT to_regclass('public.step_outcomes')::text AS name`.execute(sqlOf(db));
    expect(outcomeTable.rows).toEqual([{ name: 'step_outcomes' }]);
    const seeded = await sqlOf(db).selectFrom('accounts').select(['id', 'account_id']).execute();
    expect(seeded).toEqual([{ id: STAR_ID, account_id: '*' }]);
    expect(await migrateToLatest(tdb.db)).toEqual([]);
  });

  it('marks legacy running attempts as started while other statuses remain unstarted', async () => {
    const { db } = await scratchDb('migrate_job_attempt');
    const kysely = sqlOf(db);
    const initial = await readFile(
      new URL('../../migrations/0001_init.sql', import.meta.url),
      'utf8',
    );
    await sql.raw(initial).execute(kysely);
    await sql`CREATE TABLE kysely_migration (name varchar(255) PRIMARY KEY, timestamp varchar(255) NOT NULL)`.execute(
      kysely,
    );
    await sql`INSERT INTO kysely_migration (name, timestamp) VALUES ('0001_init', '2026-01-01T00:00:00.000Z')`.execute(
      kysely,
    );
    const statuses = ['queued', 'running', 'done', 'dead'] as const;
    for (const status of statuses) {
      await kysely
        .insertInto('jobs')
        .values(jobRow({ status, attempts: 1 }))
        .execute();
    }

    expect(await migrateToLatest(db)).toEqual([
      '0002_job_attempt_started',
      '0003_step_outcomes',
      '0004_cancel_intents',
      '0005_run_order',
    ]);
    const result = await sql<{ status: string; attempt_started: boolean }>`
      SELECT status, attempt_started FROM jobs ORDER BY status
    `.execute(kysely);
    expect(result.rows).toEqual([
      { status: 'dead', attempt_started: false },
      { status: 'done', attempt_started: false },
      { status: 'queued', attempt_started: false },
      { status: 'running', attempt_started: true },
    ]);
  });

  it('backfills pending and dead cancellation jobs but excludes completed jobs', async () => {
    const { db } = await scratchDb('migrate_cancellation_backfill');
    await migrateToLatest(db);
    const q = sqlOf(db);
    await sql`DROP TABLE cancellation_intents`.execute(q);
    await sql`ALTER TABLE runs DROP COLUMN creation_seq`.execute(q);
    await sql`DELETE FROM kysely_migration WHERE name IN ('0004_cancel_intents', '0005_run_order')`.execute(
      q,
    );
    const versionId = randomUUID();
    await withTx(db, (tx) =>
      createAutomation(tx, {
        id: randomUUID(),
        versionId,
        accountId: 'acct',
        name: 'a',
        definition: {},
        now: T0,
      }),
    );
    for (const status of ['queued', 'running', 'dead', 'done'] as const) {
      await q
        .insertInto('jobs')
        .values(
          jobRow({
            kind: 'cancel_runs',
            status,
            payload: {
              body: {
                automationVersionId: versionId,
                requestId: status,
                requestedAt:
                  status === 'queued' ? '2026-01-01T00:00:00.1239999Z' : T0.toISOString(),
              },
            },
          }),
        )
        .execute();
    }
    await sql
      .raw(
        await readFile(
          new URL('../../migrations/0004_cancel_intents.sql', import.meta.url),
          'utf8',
        ),
      )
      .execute(q);
    await sql`UPDATE kysely_migration SET timestamp = CASE name WHEN '0001_init' THEN '2000-01-01T00:00:00.000Z' WHEN '0002_job_attempt_started' THEN '2000-01-02T00:00:00.000Z' ELSE '2000-01-03T00:00:00.000Z' END`.execute(
      q,
    );
    await sql`INSERT INTO kysely_migration (name, timestamp) VALUES ('0004_cancel_intents', '2000-01-04T00:00:00.000Z')`.execute(
      q,
    );
    const error = asError(await rejectionOf(migrateToLatest(db)));
    expect(asError(error.cause).message).toContain('resolve pending cancellation intents');
    expect(error.message).toContain('0005_run_order');
    const column = await sql<{
      n: number;
    }>`SELECT count(*)::int AS n FROM information_schema.columns WHERE table_name = 'runs' AND column_name = 'creation_seq'`.execute(
      q,
    );
    expect(column.rows[0]?.n).toBe(0);
    expect(
      await q
        .selectFrom('cancellation_intents')
        .select('request_id')
        .orderBy('request_id')
        .execute(),
    ).toEqual([{ request_id: 'dead' }, { request_id: 'queued' }, { request_id: 'running' }]);
    await withTx(db, (tx) =>
      clearCancellationIntent(tx, {
        versionId,
        requestId: 'queued',
        requestedAt: new Date('2026-01-01T00:00:00.1239999Z'),
      }),
    );
    expect(
      await q
        .selectFrom('cancellation_intents')
        .select('request_id')
        .where('request_id', '=', 'queued')
        .execute(),
    ).toEqual([]);
    await q.updateTable('jobs').set({ status: 'done' }).where('kind', '=', 'cancel_runs').execute();
    await q.deleteFrom('cancellation_intents').execute();
    expect(await migrateToLatest(db)).toEqual(['0005_run_order']);
  });

  it.each([
    { name: 'empty', body: {}, payload_v: 1 },
    { name: 'version', body: {}, payload_v: 2 },
    {
      name: 'tomorrow',
      body: { automationVersionId: randomUUID(), requestId: 'x', requestedAt: 'tomorrow' },
      payload_v: 1,
    },
    {
      name: 'date',
      body: { automationVersionId: randomUUID(), requestId: 'x', requestedAt: '2026-01-01' },
      payload_v: 1,
    },
    {
      name: 'numeric',
      body: { automationVersionId: randomUUID(), requestId: 123, requestedAt: T0.toISOString() },
      payload_v: 1,
    },
    {
      name: 'extra',
      body: {
        automationVersionId: randomUUID(),
        requestId: 'x',
        requestedAt: T0.toISOString(),
        extra: true,
      },
      payload_v: 1,
    },
  ])('rejects invalid pending cancellation payloads without partial schema', async (invalid) => {
    const { db } = await scratchDb(`migrate_cancel_invalid_${invalid.name}`);
    await migrateToLatest(db);
    const q = sqlOf(db);
    await sql`DROP TABLE cancellation_intents`.execute(q);
    await sql`ALTER TABLE runs DROP COLUMN creation_seq`.execute(q);
    await sql`DELETE FROM kysely_migration WHERE name IN ('0004_cancel_intents', '0005_run_order')`.execute(
      q,
    );
    await q
      .insertInto('jobs')
      .values(
        jobRow({
          kind: 'cancel_runs',
          payload: { body: invalid.body },
          payload_v: invalid.payload_v,
        }),
      )
      .execute();
    const error = asError(await rejectionOf(migrateToLatest(db)));
    expect(error.message).toContain('0004_cancel_intents');
    expect(asError(error.cause).message).toContain(
      invalid.payload_v === 2
        ? 'unsupported legacy cancel_runs payload version'
        : 'invalid legacy cancel_runs body',
    );
    const result = await sql<{
      name: string | null;
    }>`SELECT to_regclass('public.cancellation_intents')::text AS name`.execute(q);
    expect(result.rows).toEqual([{ name: null }]);
  });

  // jobs is the last CREATE TABLE in 0001_init.sql, so every earlier statement ran before the failure.
  it('a failing migration throws naming it and leaves no partial schema', async () => {
    const { db } = await scratchDb('migrate_conflict');
    await sql`CREATE TABLE jobs (id int)`.execute(sqlOf(db));

    const err = asError(await rejectionOf(migrateToLatest(db)));
    expect(err.message).toContain('0001_init');
    expect(pgErrorCode(err.cause)).toBe('42P07');

    const left = await sql<{
      automations: string | null;
      accounts: string | null;
      history: string | null;
    }>`
      SELECT to_regclass('public.automations')::text AS automations,
             to_regclass('public.accounts')::text AS accounts,
             to_regclass('public.kysely_migration')::text AS history
    `.execute(sqlOf(db));
    expect(left.rows).toEqual([{ automations: null, accounts: null, history: 'kysely_migration' }]);
    const count = await sql<{ n: number }>`SELECT count(*)::int AS n FROM kysely_migration`.execute(
      sqlOf(db),
    );
    expect(count.rows).toEqual([{ n: 0 }]);
  });
});

describe(`${ADR_0001_ISOLATION}: withTx`, () => {
  resetBeforeEach();

  it("withTx commits the callback's writes and returns its value", async () => {
    const result = await withTx(tdb.db, async (tx) => {
      await sqlOf(tx).insertInto('contacts').values(contactRow()).execute();
      return 42;
    });

    expect(result).toBe(42);
    expect(await contactIgsids()).toEqual(['u-1']);
  });

  it("withTx rolls back and rethrows the callback's error", async () => {
    const boom = new Error('boom');

    await expect(
      withTx(tdb.db, async (tx) => {
        await sqlOf(tx).insertInto('contacts').values(contactRow()).execute();
        throw boom;
      }),
    ).rejects.toBe(boom);
    expect(await contactIgsids()).toEqual([]);
  });

  // Postgres defaults to READ COMMITTED, so the database default is raised to make this able to fail.
  it('withTx runs READ COMMITTED', async () => {
    const { db } = await scratchDb('iso_default');
    await sql`ALTER DATABASE ${sql.id('iso_default')} SET default_transaction_isolation = 'serializable'`.execute(
      tdb.sql,
    );

    expect(await setting(db, 'transaction_isolation')).toBe('serializable');
    expect(await withTx(db, (tx) => setting(tx, 'transaction_isolation'))).toBe('read committed');
  });
});

describe(`${ADR_0001_ISOLATION}: error helpers`, () => {
  it('pgErrorCode and isSerializationFailure read the SQLSTATE', () => {
    expect(pgErrorCode({ code: '40001' })).toBe('40001');
    expect(pgErrorCode({ code: '57014' })).toBe('57014');
    const notPg = [
      new Error('x'),
      null,
      undefined,
      '40001',
      { code: 40_001 },
      { code: 'ECONNREFUSED' },
    ];
    expect(notPg.map((v) => pgErrorCode(v))).toEqual(notPg.map(() => null));
    expect(isSerializationFailure({ code: '40001' })).toBe(true);
    expect(isSerializationFailure({ code: '40P01' })).toBe(false);
    expect(isSerializationFailure(undefined)).toBe(false);
  });

  it('sqlOf rejects a value that is not a handle', () => {
    expect(() => sqlOf({} as Db)).toThrow(TypeError);
  });
});

describe(`${ADR_0006_TIMEOUT}`, () => {
  it('statementTimeoutMs cancels a slow statement with SQLSTATE 57014', async () => {
    const slow = withTx(
      tdb.db,
      async (tx) => {
        await sql`SELECT pg_sleep(5)`.execute(sqlOf(tx));
      },
      { statementTimeoutMs: 100 },
    );

    expect(pgErrorCode(await rejectionOf(slow))).toBe('57014');
  });

  // One pooled connection, and a committed tx: a session-level SET would still show afterwards.
  it('statementTimeoutMs is local to the transaction', async () => {
    const db = createDb(new pg.Pool({ connectionString: tdb.url, max: 1 }));
    try {
      const inside = await withTx(db, (tx) => setting(tx, 'statement_timeout'), {
        statementTimeoutMs: 100,
      });

      expect(inside).toBe('100ms');
      expect(await setting(db, 'statement_timeout')).toBe('0');
    } finally {
      await destroyDb(db);
    }
  });

  it.each([0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY])(
    'rejects statementTimeoutMs %s before running the callback',
    async (ms) => {
      const fn = vi.fn<(tx: Tx) => Promise<number>>(() => Promise.resolve(1));

      const err = await rejectionOf(withTx(tdb.db, fn, { statementTimeoutMs: ms }));
      expect(err).toBeInstanceOf(RangeError);
      expect(asError(err).message).toBe(
        `withTx: statementTimeoutMs must be a positive integer: ${String(ms)}`,
      );
      expect(fn).not.toHaveBeenCalled();
    },
  );
});

describe('test database helper', () => {
  it("reset() truncates app tables and re-seeds the '*' row", async () => {
    await tdb.sql
      .updateTable('accounts')
      .set({ sends_paused_until: T0 })
      .where('account_id', '=', '*')
      .execute();
    await tdb.sql.insertInto('accounts').values(accountRow('instagram', 'acc-1')).execute();
    await insertJob(jobRow());

    await tdb.reset();

    const accounts = await tdb.sql
      .selectFrom('accounts')
      .select(['account_id', 'sends_paused_until'])
      .execute();
    expect(accounts).toEqual([{ account_id: '*', sends_paused_until: null }]);
    expect(await tdb.sql.selectFrom('jobs').selectAll().execute()).toEqual([]);
    const history = await sql<{ name: string }>`SELECT name FROM kysely_migration`.execute(tdb.sql);
    expect(history.rows.map((row) => row.name).toSorted()).toEqual([
      '0001_init',
      '0002_job_attempt_started',
      '0003_step_outcomes',
      '0004_cancel_intents',
      '0005_run_order',
    ]);
  });
});

describe(`${ADR_0006_CODEGEN}`, () => {
  let check: { url: string; db: Db };

  beforeAll(async () => {
    check = await scratchDb('codegen_check');
    await migrateToLatest(check.db);
  });

  it('the check passes on the committed src/db/types.ts', async () => {
    expect(await checkTypes(check.url, TYPES_FILE)).toBeNull();
  });

  it('the codegen output excludes kysely_migration and kysely_migration_lock', async () => {
    const tables = await sql<{ tablename: string }>`
      SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE 'kysely%'
    `.execute(sqlOf(check.db));
    expect(tables.rows.map((r) => r.tablename).toSorted()).toEqual([
      'kysely_migration',
      'kysely_migration_lock',
    ]);

    const dir = await mkdtemp(join(tmpdir(), 'schema-test-'));
    try {
      const out = join(dir, 'types.ts');
      await generateTypes(check.url, out);
      const generated = await readFile(out, 'utf8');
      expect(generated).toContain('export interface DB');
      expect(generated).toContain('accounts: Accounts');
      expect(generated).not.toContain('kysely_migration');
      expect(generated).not.toContain('kysely_migration_lock');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }

    const committed = await readFile(TYPES_FILE, 'utf8');
    expect(committed).not.toContain('kysely_migration');
    expect(committed).not.toContain('kysely_migration_lock');
  });

  it('the check rejects with ENOENT naming a missing committed file', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'schema-test-'));
    try {
      const missing = join(dir, 'types.ts');
      await expect(checkTypes(check.url, missing)).rejects.toMatchObject({
        code: 'ENOENT',
        path: missing,
      });
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  it('the check fails after a schema change without regeneration', async () => {
    const drift = await scratchDb('codegen_drift');
    await migrateToLatest(drift.db);
    await sql`ALTER TABLE accounts ADD COLUMN zz_unregenerated text`.execute(sqlOf(drift.db));

    const diff = await checkTypes(drift.url, TYPES_FILE);
    expect(diff).toMatch(/is out of date/);
    expect(diff).toMatch(/^\+ .*zz_unregenerated/m);
  });
});

describe('diffTypes', () => {
  it('reports added and removed lines and ignores a trailing newline', () => {
    expect(diffTypes('a\nb', 'a\nb\n')).toBeNull();
    expect(diffTypes('a\nb\n', 'a\nc\n')).toBe('- b\n+ c');
    expect(diffTypes('a\nb', 'a\nc\n')).toBe('- b\n+ c');
    expect(diffTypes('a\nb', 'b\na')).toContain('different order');
  });
});
