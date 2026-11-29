import type { Clock } from '#clock/clock';
import { sql } from 'kysely';

export interface Lease {
  now(): Date;
}

export const countIds = (eb: { fn: (name: string) => unknown }) => eb.fn('count');

export function claimQuery(clock: Clock, startedAt: string) {
  const now = clock.now();
  const started = new Date(startedAt);
  return sql`update jobs set lease_until = ${now} where started_at < ${started}`;
}
