import { PostgreSqlContainer } from '@testcontainers/postgresql';
import { sql, type Kysely, type Selectable } from 'kysely';
import pg from 'pg';
import { createDb, destroyDb, sqlOf, type Db } from '#db/connection';
import { migrateToLatest } from '#db/migrator';
import type { DB } from '#db/types';
import { PG_IMAGE } from './pg-image.ts';

export type TestDatabase = {
  db: Db;
  pool: pg.Pool;
  url: string;
  sql: Kysely<DB>;
  reset(): Promise<void>;
  stop(): Promise<void>;
};

export async function startTestDatabase(): Promise<TestDatabase> {
  const container = await new PostgreSqlContainer(PG_IMAGE).start();
  const url = container.getConnectionUri();
  const pool = new pg.Pool({ connectionString: url });
  const db = createDb(pool);
  const kysely = sqlOf(db);
  const stop = async (): Promise<void> => {
    try {
      await destroyDb(db);
    } finally {
      await container.stop();
    }
  };

  let seed: Selectable<DB['accounts']>;
  try {
    await migrateToLatest(db);
    seed = await kysely
      .selectFrom('accounts')
      .selectAll()
      .where('account_id', '=', '*')
      .executeTakeFirstOrThrow();
  } catch (err) {
    await stop();
    throw err;
  }

  return {
    db,
    pool,
    url,
    sql: kysely,
    async reset() {
      await kysely.transaction().execute(async (trx) => {
        const { rows } = await sql<{ tablename: string }>`
          SELECT tablename FROM pg_tables
          WHERE schemaname = 'public'
            AND tablename NOT IN ('kysely_migration', 'kysely_migration_lock')
        `.execute(trx);
        await sql`TRUNCATE TABLE ${sql.join(rows.map((r) => sql.table(r.tablename)))} CASCADE`.execute(
          trx,
        );
        // Re-inserting the captured row keeps 0001_init.sql the only source of the seed values.
        await trx.insertInto('accounts').values(seed).execute();
      });
    },
    stop,
  };
}
