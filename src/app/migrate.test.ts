import { spawnSync } from 'node:child_process';
import { readdirSync } from 'node:fs';
import { Writable } from 'node:stream';
import { fileURLToPath } from 'node:url';
import pino from 'pino';
import type { Logger } from 'pino';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { pgErrorCode, withTx } from '#db/connection';
import { migrateToLatest } from '#db/migrator';
import { enqueue } from '#jobs/enqueue';
import { inboxKey } from '#jobs/kinds';
import { ReaderRemovalBlocked, poolErrorListener, runMigrate } from './migrate.ts';

const ADR_0001_READER_REMOVAL =
  'ADR-0001: "Reader removal is blocked while a non-terminal job of that kind and version exists."';
const ADR_0006_MIGRATE =
  'ADR-0006: "`pnpm db:migrate` (`src/app/migrate.ts`) is the one-shot pre-deploy step, run before new code starts"';

const T0 = new Date('2026-01-01T12:00:00.000Z');
const REPO_ROOT = fileURLToPath(new URL('../..', import.meta.url));
const MIGRATION_NAMES = readdirSync(new URL('../../migrations', import.meta.url))
  .filter((f) => f.endsWith('.sql'))
  .map((f) => f.slice(0, -'.sql'.length));
const PROCESS_INBOX_V1 = [{ kind: 'process_inbox', payloadV: 1 }] as const;
const PINO_INFO = 30;
const PINO_ERROR = 50;
const SECRET = 'sentinel-pw';
const SPAWN_TIMEOUT_MS = 60_000;

type Line = Record<string, unknown>;
type Capture = { logger: Logger; lines: () => Line[]; raw: () => string };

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

function isRecord(v: unknown): v is Line {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function parseLines(raw: string): Line[] {
  return raw
    .split('\n')
    .filter((l) => l !== '')
    .map((l) => {
      const parsed: unknown = JSON.parse(l);
      if (!isRecord(parsed)) throw new Error(`log line is not a JSON object: ${l}`);
      return parsed;
    });
}

// Plain pino without redaction, so a secret in a log line is not masked.
function capture(): Capture {
  const chunks: string[] = [];
  const destination = new Writable({
    write(chunk: Buffer, _enc, cb: () => void) {
      chunks.push(chunk.toString('utf8'));
      cb();
    },
  });
  const raw = (): string => chunks.join('');
  return { logger: pino({ level: 'debug' }, destination), lines: () => parseLines(raw()), raw };
}

// Resolves with the rejection so a test can assert on it; a resolved runMigrate fails the test.
async function migrateError(
  removedReaders: readonly { kind: 'process_inbox'; payloadV: number }[],
): Promise<unknown> {
  try {
    await runMigrate({ db: tdb.db, log: capture().logger, removedReaders });
  } catch (err) {
    return err;
  }
  throw new Error('expected runMigrate to reject');
}

async function enqueueInbox(eventId: string): Promise<void> {
  await withTx(tdb.db, (tx) =>
    enqueue(tx, {
      kind: 'process_inbox',
      body: { inboxEventId: eventId },
      payloadV: 1,
      dedupeKey: inboxKey(eventId),
      accountId: null,
      runAt: T0,
      now: T0,
      envelope: {},
    }),
  );
}

async function tableExists(name: string): Promise<boolean> {
  const { rows } = await tdb.pool.query<{ present: boolean }>(
    'SELECT to_regclass($1) IS NOT NULL AS present',
    [`public.${name}`],
  );
  return rows[0]?.present ?? false;
}

async function appliedMigrationCount(): Promise<number> {
  const { rows } = await tdb.pool.query<{ n: number }>(
    'SELECT count(*)::int AS n FROM kysely_migration',
  );
  return rows[0]?.n ?? 0;
}

describe(`${ADR_0001_READER_REMOVAL}`, () => {
  it('a queued job of the removed kind and version blocks the migration until it is done', async () => {
    // Three jobs, so the count in the message cannot be mistaken for the version.
    await enqueueInbox('e-1');
    await enqueueInbox('e-2');
    await enqueueInbox('e-3');

    const err = await migrateError(PROCESS_INBOX_V1);

    expect(err).toBeInstanceOf(ReaderRemovalBlocked);
    const message = err instanceof Error ? err.message : '';
    expect(message).toContain('process_inbox');
    expect(message).toMatch(/(?<!\d)1(?!\d)/);
    expect(message).toMatch(/(?<!\d)3(?!\d)/);

    await tdb.sql
      .updateTable('jobs')
      .set({ status: 'done', finished_at: T0 })
      .where('kind', '=', 'process_inbox')
      .execute();

    await expect(
      runMigrate({ db: tdb.db, log: capture().logger, removedReaders: PROCESS_INBOX_V1 }),
    ).resolves.toBeUndefined();
  });

  it('a live job of another version of the kind does not block removing this one', async () => {
    await enqueueInbox('e-1');

    await expect(
      runMigrate({
        db: tdb.db,
        log: capture().logger,
        removedReaders: [{ kind: 'process_inbox', payloadV: 2 }],
      }),
    ).resolves.toBeUndefined();
  });

  it('a later removed reader with live jobs blocks even when an earlier one has none', async () => {
    await enqueueInbox('e-1');

    const err = await migrateError([
      { kind: 'process_inbox', payloadV: 2 },
      { kind: 'process_inbox', payloadV: 1 },
    ]);

    expect(err).toBeInstanceOf(ReaderRemovalBlocked);
  });

  it('with no removed reader listed, live jobs do not block the migration', async () => {
    await enqueueInbox('e-1');

    await expect(
      runMigrate({ db: tdb.db, log: capture().logger, removedReaders: [] }),
    ).resolves.toBeUndefined();
  });
});

describe('runMigrate on a database with no schema yet', () => {
  // startTestDatabase always migrates, so dropping the schema gives a first-ever deploy.
  beforeEach(async () => {
    await tdb.pool.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public');
  });

  // Rebuilds from an empty schema, so a failed run or a hand-made jobs table cannot break later suites.
  afterEach(async () => {
    await tdb.pool.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public');
    await migrateToLatest(tdb.db);
  });

  it('migrates to latest with a removed reader listed and logs the applied migrations at info', async () => {
    const logs = capture();

    await runMigrate({ db: tdb.db, log: logs.logger, removedReaders: PROCESS_INBOX_V1 });

    expect(await tableExists('jobs')).toBe(true);
    const info = logs.lines().filter((l) => l['level'] === PINO_INFO);
    for (const name of MIGRATION_NAMES) {
      expect(info.some((l) => JSON.stringify(l).includes(name))).toBe(true);
    }
  });

  it('a second run is a no-op', async () => {
    await runMigrate({ db: tdb.db, log: capture().logger, removedReaders: PROCESS_INBOX_V1 });
    const applied = await appliedMigrationCount();
    const second = capture();

    await runMigrate({ db: tdb.db, log: second.logger, removedReaders: PROCESS_INBOX_V1 });

    expect(await appliedMigrationCount()).toBe(applied);
    expect(applied).toBe(MIGRATION_NAMES.length);
    for (const name of MIGRATION_NAMES) expect(second.raw()).not.toContain(name);
  });

  it('checks removed readers before migrating, so a blocked deploy leaves the schema untouched', async () => {
    // Only the columns the live-job count reads; a migration run first would collide with it.
    await tdb.pool.query('CREATE TABLE jobs (kind text, status text, payload_v int)');
    await tdb.pool.query(
      "INSERT INTO jobs (kind, status, payload_v) VALUES ('process_inbox', 'queued', 1)",
    );

    const err = await migrateError(PROCESS_INBOX_V1);

    expect(err).toBeInstanceOf(ReaderRemovalBlocked);
    expect(await tableExists('kysely_migration')).toBe(false);
  });
});

describe('runMigrate error propagation', () => {
  it('an error other than a missing jobs table propagates from the reader check', async () => {
    await tdb.pool.query('ALTER TABLE jobs RENAME COLUMN payload_v TO payload_version');
    try {
      const err = await migrateError(PROCESS_INBOX_V1);

      expect(pgErrorCode(err)).toBe('42703');
      expect(err).not.toBeInstanceOf(ReaderRemovalBlocked);
    } finally {
      await tdb.pool.query('ALTER TABLE jobs RENAME COLUMN payload_version TO payload_v');
    }
  });
});

describe('poolErrorListener', () => {
  it('logs a pool error at error level without throwing or logging secrets', () => {
    const logs = capture();
    const poolError = Object.assign(new Error('Connection terminated unexpectedly'), {
      connectionString: `postgres://migrate:${SECRET}@db.internal:5432/app`,
    });

    expect(() => poolErrorListener(logs.logger)(poolError)).not.toThrow();

    expect(logs.lines().filter((l) => l['level'] === PINO_ERROR)).toHaveLength(1);
    expect(logs.raw()).toContain('Connection terminated unexpectedly');
    expect(logs.raw()).not.toContain(SECRET);
  });
});

describe(`${ADR_0006_MIGRATE}`, () => {
  it('run directly against an unreachable database it exits 1 with an error log and no secrets', () => {
    const child = spawnSync(process.execPath, ['src/app/migrate.ts'], {
      cwd: REPO_ROOT,
      env: {
        PATH: process.env['PATH'],
        DATABASE_URL: `postgres://migrate:${SECRET}@127.0.0.1:1/app`,
        LOG_LEVEL: 'info',
      },
      encoding: 'utf8',
      timeout: SPAWN_TIMEOUT_MS,
    });

    expect(child.status).toBe(1);
    const output = `${child.stdout}${child.stderr}`;
    expect(parseLines(child.stdout).some((l) => l['level'] === PINO_ERROR)).toBe(true);
    expect(output).not.toContain(SECRET);
  });
});
