import { Kysely, PostgresDialect, sql, type Transaction } from 'kysely';
import type { Pool } from 'pg';
import type { DB } from './types.ts';

declare const dbBrand: unique symbol;
declare const txBrand: unique symbol;
export interface Db {
  readonly [dbBrand]: true;
}
export interface Tx {
  readonly [txBrand]: true;
}

class DbHandle implements Db {
  declare readonly [dbBrand]: true;
  readonly kysely: Kysely<DB>;

  constructor(kysely: Kysely<DB>) {
    this.kysely = kysely;
  }
}

class TxHandle implements Tx {
  declare readonly [txBrand]: true;
  readonly trx: Transaction<DB>;

  constructor(trx: Transaction<DB>) {
    this.trx = trx;
  }
}

export function createDb(pool: Pool): Db {
  return new DbHandle(new Kysely<DB>({ dialect: new PostgresDialect({ pool }) }));
}

export function sqlOf(h: Db | Tx): Kysely<DB> {
  if (h instanceof DbHandle) return h.kysely;
  if (h instanceof TxHandle) return h.trx;
  throw new TypeError('sqlOf: expected a Db or Tx handle from #db/connection');
}

export async function withTx<T>(
  db: Db,
  fn: (tx: Tx) => Promise<T>,
  opts?: { statementTimeoutMs?: number },
): Promise<T> {
  const ms = opts?.statementTimeoutMs;
  if (ms !== undefined && (!Number.isSafeInteger(ms) || ms <= 0)) {
    throw new RangeError(`withTx: statementTimeoutMs must be a positive integer: ${String(ms)}`);
  }
  if (!(db instanceof DbHandle)) throw new TypeError('withTx: expected a Db handle from createDb');
  return db.kysely
    .transaction()
    .setIsolationLevel('read committed')
    .execute(async (trx) => {
      // SET takes no bind parameters; sql.raw is safe because ms is a validated safe integer.
      if (ms !== undefined) {
        await sql.raw(`SET LOCAL statement_timeout = ${String(ms)}`).execute(trx);
      }
      return fn(new TxHandle(trx));
    });
}

// Every SQLSTATE is five characters with a digit, so Node errno codes like EPIPE map to null.
export function pgErrorCode(err: unknown): string | null {
  if (typeof err === 'object' && err !== null && 'code' in err && typeof err.code === 'string') {
    return /^(?=.*\d)[0-9A-Z]{5}$/.test(err.code) ? err.code : null;
  }
  return null;
}

// Callers treat a serialization failure as a lost CAS (ADR-0001).
export function isSerializationFailure(err: unknown): boolean {
  return pgErrorCode(err) === '40001';
}

/** Also ends the underlying pg pool, so callers must not call pool.end() themselves. */
export async function destroyDb(db: Db): Promise<void> {
  if (!(db instanceof DbHandle)) {
    throw new TypeError('destroyDb: expected a Db handle from createDb');
  }
  await db.kysely.destroy();
}
