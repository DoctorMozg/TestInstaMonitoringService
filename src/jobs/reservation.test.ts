import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import pino from 'pino';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { withTx } from '#db/connection';
import { PostCommit } from '#shared/post-commit';
import { activate } from './activate.ts';
import { claim } from './claim.ts';
import { heartbeat } from './heartbeat.ts';
import { release, reschedule } from './results.ts';

const NOW = new Date('2026-01-01T12:00:00.000Z');
const LEASE_MS = 60_000;
const log = pino({ level: 'silent' });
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
    kind?: 'process_inbox' | 'send_prompt';
    attempts?: number;
    max?: number;
    payload?: unknown;
  } = {},
) {
  const id = randomUUID();
  await tdb.sql
    .insertInto('jobs')
    .values({
      id,
      kind: opts.kind ?? 'process_inbox',
      payload: JSON.stringify(opts.payload ?? { envelope: {}, body: {} }),
      payload_v: 1,
      account_id: opts.kind === 'send_prompt' ? 'acct-a' : null,
      priority: 1,
      run_at: NOW,
      attempts: opts.attempts ?? 0,
      max_attempts: opts.max ?? 3,
      status: 'queued',
      lease_token: null,
      lease_until: null,
      dedupe_key: null,
      created_at: NOW,
      finished_at: null,
      first_released_at: null,
      last_error: null,
      attempt_started: false,
    })
    .execute();
  return id;
}

async function poll() {
  return claim(tdb.db, {
    hooks: testDeadHooks,
    now: clock.now(),
    limit: 5,
    leaseMs: LEASE_MS,
    log,
  });
}

async function state(id: string) {
  return tdb.sql
    .selectFrom('jobs')
    .select(['attempts', 'attempt_started', 'status'])
    .where('id', '=', id)
    .executeTakeFirstOrThrow();
}

describe('reserved and activated job attempts', () => {
  it('reclaims an unstarted final attempt without charging it', async () => {
    const id = await seed({ attempts: 2 });
    const [first] = await poll();
    expect(first?.attempts).toBe(2);
    clock.advance(LEASE_MS + 1);
    const [second] = await poll();
    expect(second?.attempts).toBe(2);
    if (first === undefined || second === undefined) throw new Error('missing reservation');
    expect(
      await withTx(tdb.db, (tx) =>
        activate(tx, { id, leaseToken: first.leaseToken }, clock, new AbortController().signal),
      ),
    ).toEqual({ status: 'lease_lost' });
    expect(
      await withTx(tdb.db, (tx) =>
        activate(tx, { id, leaseToken: second.leaseToken }, clock, new AbortController().signal),
      ),
    ).toEqual({ status: 'activated', attempts: 3 });
    clock.advance(LEASE_MS + 1);
    expect(await poll()).toEqual([]);
    expect(await state(id)).toEqual({ attempts: 3, attempt_started: false, status: 'dead' });
  });

  it('does not refund an uncharged reservation when released or rescheduled', async () => {
    for (const transition of ['release', 'reschedule'] as const) {
      const id = await seed({ attempts: 2 });
      const [job] = await poll();
      if (job === undefined) throw new Error('missing reservation');
      const lease = { id, leaseToken: job.leaseToken };
      if (transition === 'release')
        await withTx(tdb.db, (tx) =>
          release(tx, lease, { hooks: testDeadHooks, now: clock.now(), post: new PostCommit() }),
        );
      else await withTx(tdb.db, (tx) => reschedule(tx, lease, clock.now()));
      expect(await state(id)).toEqual({ attempts: 2, attempt_started: false, status: 'queued' });
      await tdb.sql.deleteFrom('jobs').where('id', '=', id).execute();
    }
  });

  it('does not revive an expired activated lease with a heartbeat', async () => {
    const id = await seed();
    const [job] = await poll();
    if (job === undefined) throw new Error('missing reservation');
    const lease = { id, leaseToken: job.leaseToken };
    expect(
      await withTx(tdb.db, (tx) => activate(tx, lease, clock, new AbortController().signal)),
    ).toEqual({ status: 'activated', attempts: 1 });
    clock.advance(LEASE_MS);
    expect(await withTx(tdb.db, (tx) => heartbeat(tx, lease, { clock, leaseMs: LEASE_MS }))).toBe(
      false,
    );
    const row = await tdb.sql
      .selectFrom('jobs')
      .select('lease_until')
      .where('id', '=', id)
      .executeTakeFirstOrThrow();
    expect(row.lease_until).toEqual(clock.now());
  });

  it('keeps exhausted jobs dead-pending after a hook failure', async () => {
    const id = await seed({ kind: 'send_prompt', attempts: 3 });
    expect(await poll()).toEqual([]);
    expect((await state(id)).status).toBe('running');
    clock.advance(LEASE_MS + 1);
    expect(await poll()).toEqual([]);
    expect(await state(id)).toMatchObject({ status: 'running', attempts: 3 });
  });
});
