import { sql } from 'kysely';
import { sqlOf, type Tx } from './connection.ts';
import type { Platform } from './enums.ts';

export type UserKey = { platform: Platform; accountId: string; igsid: string };

// Released at commit or rollback; Postgres lets the same transaction take it again without blocking.
// The ::text casts let Postgres type the bound parameters under ||.
export async function lockUserKey(tx: Tx, key: UserKey): Promise<void> {
  await sql`SELECT pg_advisory_xact_lock(hashtextextended(${key.platform}::text || ':' || ${key.accountId}::text || ':' || ${key.igsid}::text, 0))`.execute(
    sqlOf(tx),
  );
}
