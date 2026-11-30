import { randomUUID } from 'node:crypto';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { withTx } from '#db/connection';
import type { Json } from '#db/types';
import { KIND_SPECS, type JobKind } from './kinds.ts';
import { liveJobsOfVersion } from './versions.ts';

const ADR_0001_LIVE =
  'ADR-0001: "`liveJobsOfVersion(kind, payloadV)` | read-only: count of `queued` or `running` jobs of that kind and `payload_v`"';

const T0 = new Date('2026-01-01T12:00:00.000Z');
const LEASE_UNTIL = new Date('2026-01-01T12:00:30.000Z');

type Status = 'queued' | 'running' | 'done' | 'dead';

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

function count(kind: JobKind, payloadV: number): Promise<number> {
  return withTx(tdb.db, (tx) => liveJobsOfVersion(tx, kind, payloadV));
}

async function seedJob(kind: JobKind, status: Status, payloadV = 1): Promise<void> {
  const id = randomUUID();
  const spec = KIND_SPECS[kind];
  const running = status === 'running';
  const terminal = status === 'done' || status === 'dead';
  await tdb.sql
    .insertInto('jobs')
    .values({
      id,
      kind,
      payload: sql<Json>`CAST(${JSON.stringify({ envelope: {}, body: {} })} AS jsonb)`,
      payload_v: payloadV,
      account_id: null,
      first_released_at: null,
      priority: spec.priority,
      run_at: T0,
      attempts: status === 'queued' ? 0 : 1,
      max_attempts: spec.maxAttempts,
      status,
      lease_token: running ? randomUUID() : null,
      lease_until: running ? LEASE_UNTIL : null,
      dedupe_key: `seed:${id}`,
      last_error: status === 'dead' ? 'max_attempts' : null,
      created_at: T0,
      finished_at: terminal ? T0 : null,
    })
    .execute();
}

describe(`${ADR_0001_LIVE}`, () => {
  it('counts queued and running jobs of the kind and version, not done, dead, other kinds or versions', async () => {
    await seedJob('process_inbox', 'queued');
    await seedJob('process_inbox', 'running');
    await seedJob('process_inbox', 'done');
    await seedJob('process_inbox', 'dead');
    await seedJob('wait_timeout', 'queued');
    await seedJob('process_inbox', 'queued', 2);

    expect(await count('process_inbox', 1)).toBe(2);
    expect(await count('process_inbox', 2)).toBe(1);
  });

  it('returns 0 when no live job of the kind and version exists', async () => {
    await seedJob('process_inbox', 'done');

    expect(await count('process_inbox', 1)).toBe(0);
  });
});

describe('liveJobsOfVersion input validation', () => {
  it('rejects an unknown kind with a RangeError naming it', async () => {
    const rejection = count('bogus' as JobKind, 1);

    await expect(rejection).rejects.toThrow(RangeError);
    await expect(rejection).rejects.toThrow(/bogus/);
  });

  it.each([0, -1, 1.5, Number.NaN])(
    'rejects payloadV %s with a RangeError naming the value',
    async (payloadV) => {
      const rejection = count('process_inbox', payloadV);

      await expect(rejection).rejects.toThrow(RangeError);
      await expect(rejection).rejects.toThrow(String(payloadV));
    },
  );
});
