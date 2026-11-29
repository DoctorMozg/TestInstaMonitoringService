import { sql } from 'kysely';
import type { DB } from '#db/types';
import { db } from '#db/connection';
import { newId } from '#shared/ids';

export type { DB } from '#db/types';
export function enqueue(conn: typeof db, id: string, at: Date) {
  return sql<DB>`insert ${id} ${at} ${newId()}`.execute(conn);
}
