import type { Logger } from 'pino';
import { createDb, destroyDb, pgErrorCode, withTx, type Db } from '#db/connection';
import { migrateToLatest } from '#db/migrator';
import { REMOVED_READERS, type JobKind } from '#jobs/kinds';
import { liveJobsOfVersion } from '#jobs/versions';
import { loadConfig } from './config.ts';
import { createLogger } from './logger.ts';
import { createPools } from './pools.ts';

type RemovedReader = { kind: JobKind; payloadV: number };

export class ReaderRemovalBlocked extends Error {
  override readonly name = 'ReaderRemovalBlocked';

  constructor(kind: JobKind, payloadV: number, live: number) {
    super(
      `migrate: reader ${kind} payload_v ${String(payloadV)} is removed but ${String(live)} live jobs still use it`,
    );
  }
}

type ErrorSummary = { name: string; message: string; cause?: ErrorSummary };

// Name and message only: pg errors can carry connection details such as the URL. The cause
// is kept because migrateToLatest wraps the root failure (e.g. ECONNREFUSED) in its own error.
function summarize(err: unknown): ErrorSummary {
  if (!(err instanceof Error)) return { name: typeof err, message: String(err) };
  const summary: ErrorSummary = { name: err.name, message: err.message };
  if (err.cause !== undefined) summary.cause = summarize(err.cause);
  return summary;
}

function errorFields(err: unknown): { error: ErrorSummary } {
  return { error: summarize(err) };
}

export function poolErrorListener(log: Logger): (err: Error) => void {
  return (err) => {
    log.error(errorFields(err), 'migrate: idle pg client error');
  };
}

async function liveJobs(db: Db, log: Logger, { kind, payloadV }: RemovedReader): Promise<number> {
  try {
    return await withTx(db, (tx) => liveJobsOfVersion(tx, kind, payloadV));
  } catch (err) {
    // Before the first-ever migration there is no jobs table, so no job can be live.
    if (pgErrorCode(err) !== '42P01') throw err;
    log.info({ kind, payloadV }, 'migrate: no jobs table yet; removed reader has no live jobs');
    return 0;
  }
}

export async function runMigrate(deps: {
  db: Db;
  log: Logger;
  removedReaders: readonly RemovedReader[];
}): Promise<void> {
  const { db, log, removedReaders } = deps;
  // Every reader is checked before migrating, so a blocked deploy leaves the schema untouched.
  for (const reader of removedReaders) {
    const live = await liveJobs(db, log, reader);
    if (live > 0) throw new ReaderRemovalBlocked(reader.kind, reader.payloadV, live);
    log.debug({ kind: reader.kind, payloadV: reader.payloadV }, 'migrate: removed reader is idle');
  }
  const applied = await migrateToLatest(db);
  log.info(
    { migrations: applied },
    applied.length === 0 ? 'migrate: database already at latest' : 'migrate: applied migrations',
  );
}

async function main(env: NodeJS.ProcessEnv): Promise<void> {
  const config = loadConfig(env, 'migrate');
  const log = createLogger({ level: config.logLevel });
  const pool = createPools(config, 'migrate').worker;
  if (pool === undefined) throw new Error('migrate: createPools returned no worker pool');
  pool.on('error', poolErrorListener(log));
  const db = createDb(pool);
  try {
    await runMigrate({ db, log, removedReaders: REMOVED_READERS });
  } finally {
    // destroyDb also ends the pool.
    await destroyDb(db);
  }
}

if (import.meta.main) {
  try {
    await main(process.env);
    process.exitCode = 0;
  } catch (err) {
    // Config loading can fail before the configured logger exists, so the failure gets its own.
    createLogger({ level: 'info' }).error(errorFields(err), 'migrate failed');
    process.exitCode = 1;
  }
}
