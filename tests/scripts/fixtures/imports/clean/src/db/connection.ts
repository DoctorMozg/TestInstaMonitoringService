import { Kysely, PostgresDialect } from 'kysely';
import { jsonArrayFrom } from 'kysely/helpers/postgres';
import type { DB } from './types.ts';
import type { Clock } from '#clock/clock';
import { newId } from '#shared/ids';

export const db = new Kysely<DB>({ dialect: new PostgresDialect({ pool: {} as never }) });
export const helpers = { jsonArrayFrom, newId };
export type DbClock = Clock;
