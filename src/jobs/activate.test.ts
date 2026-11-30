import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { sqlOf, withTx } from '#db/connection';
import { activate } from './activate.ts';

const NOW = new Date('2026-01-01T12:00:00.000Z');
const LATER = new Date('2026-01-01T12:01:00.000Z');
let tdb: TestDatabase;
let clock: FakeClock;

beforeAll(async () => {
  tdb = await startTestDatabase();
});
afterAll(async () => {
  await (tdb as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await tdb.reset();
  clock = new FakeClock(NOW);
});

async function seed(
  opts: {
    attempts?: number;
    maxAttempts?: number;
    started?: boolean;
    status?: 'running' | 'queued';
    until?: Date;
  } = {},
) {
  const id = randomUUID();
  const leaseToken = randomUUID();
  const running = (opts.status ?? 'running') === 'running';
  await tdb.sql
    .insertInto('jobs')
    .values({
      id,
      kind: 'process_inbox',
      payload: { envelope: {}, body: {} },
      payload_v: 1,
      account_id: null,
      first_released_at: null,
      priority: 1,
      run_at: NOW,
      attempts: opts.attempts ?? 0,
      max_attempts: opts.maxAttempts ?? 3,
      status: opts.status ?? 'running',
      lease_token: running ? leaseToken : null,
      lease_until: running ? (opts.until ?? LATER) : null,
      dedupe_key: null,
      last_error: null,
      created_at: NOW,
      finished_at: null,
      attempt_started: opts.started ?? false,
    })
    .execute();
  return { id, leaseToken };
}

async function row(id: string) {
  return tdb.sql
    .selectFrom('jobs')
    .select(['attempts', 'attempt_started'])
    .where('id', '=', id)
    .executeTakeFirstOrThrow();
}

async function run(lease: { id: string; leaseToken: string }) {
  return withTx(tdb.db, (tx) => activate(tx, lease, clock, new AbortController().signal));
}

describe('fenced job activation', () => {
  it('charges exactly one attempt for competing activations', async () => {
    const lease = await seed({ attempts: 1 });
    const results = await Promise.all([run(lease), run(lease)]);
    expect(results.filter((result) => result.status === 'activated')).toEqual([
      { status: 'activated', attempts: 2 },
    ]);
    expect(results.filter((result) => result.status === 'lease_lost')).toHaveLength(1);
    expect(await row(lease.id)).toEqual({ attempts: 2, attempt_started: true });
  });

  it('rejects stale tokens, non-running and already started jobs', async () => {
    const active = await seed();
    const queued = await seed({ status: 'queued' });
    const started = await seed({ attempts: 1, started: true });
    expect(await run({ ...active, leaseToken: randomUUID() })).toEqual({ status: 'lease_lost' });
    expect(await run(queued)).toEqual({ status: 'lease_lost' });
    expect(await run(started)).toEqual({ status: 'lease_lost' });
    expect(await row(active.id)).toEqual({ attempts: 0, attempt_started: false });
  });

  it('rejects leases at or before expiration', async () => {
    for (const until of [NOW, new Date(NOW.getTime() - 1)]) {
      const lease = await seed({ until });
      expect(await run(lease)).toEqual({ status: 'lease_lost' });
      expect(await row(lease.id)).toEqual({ attempts: 0, attempt_started: false });
    }
  });

  it('activates the last available attempt', async () => {
    const lease = await seed({ attempts: 2, maxAttempts: 3 });
    expect(await run(lease)).toEqual({ status: 'activated', attempts: 3 });
    expect(await row(lease.id)).toEqual({ attempts: 3, attempt_started: true });
  });

  it('does not activate an exhausted job', async () => {
    const lease = await seed({ attempts: 3, maxAttempts: 3 });
    expect(await run(lease)).toEqual({ status: 'exhausted' });
    expect(await row(lease.id)).toEqual({ attempts: 3, attempt_started: false });
  });

  it('rolls activation back with its transaction', async () => {
    const lease = await seed();
    await expect(
      withTx(tdb.db, async (tx) => {
        expect(await activate(tx, lease, clock, new AbortController().signal)).toEqual({
          status: 'activated',
          attempts: 1,
        });
        throw new Error('rollback');
      }),
    ).rejects.toThrow('rollback');
    expect(await row(lease.id)).toEqual({ attempts: 0, attempt_started: false });
    expect(await run(lease)).toEqual({ status: 'activated', attempts: 1 });
  });

  it.each(['expiry', 'abort'] as const)(
    'checks %s after waiting for the row lock',
    async (mode) => {
      const controller = new AbortController();
      const lease = await seed();
      const locked = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      const holder = withTx(tdb.db, async (tx) => {
        await sqlOf(tx)
          .selectFrom('jobs')
          .select('id')
          .where('id', '=', lease.id)
          .forUpdate()
          .executeTakeFirstOrThrow();
        locked.resolve();
        await release.promise;
      });
      await locked.promise;
      const pid = Promise.withResolvers<number>();
      const activation = withTx(tdb.db, async (tx) => {
        const result = await sql<{ pid: number }>`select pg_backend_pid() as pid`.execute(
          sqlOf(tx),
        );
        pid.resolve(result.rows[0]!.pid);
        return activate(tx, lease, clock, controller.signal);
      });
      try {
        const backend = await pid.promise;
        const timeout = AbortSignal.timeout(5000);
        for (;;) {
          const result = await sql<{
            pids: number[];
          }>`select pg_blocking_pids(${backend}) as pids`.execute(tdb.sql);
          if ((result.rows[0]?.pids.length ?? 0) > 0) break;
          if (timeout.aborted) throw new Error('activation did not wait for the row lock');
          await delay(10);
        }
        if (mode === 'expiry') clock.set(LATER);
        else controller.abort();
      } finally {
        release.resolve();
        await holder;
      }
      expect(await activation).toEqual({ status: 'lease_lost' });
      expect(await row(lease.id)).toEqual({ attempts: 0, attempt_started: false });
    },
  );
});
