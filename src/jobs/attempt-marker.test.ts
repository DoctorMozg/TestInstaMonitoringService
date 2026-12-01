import { createOnDeadRegistry } from '#jobs/dead';
const testDeadHooks = createOnDeadRegistry();
import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { startTestDatabase, type TestDatabase } from '../../tests/support/postgres.ts';
import { withTx } from '#db/connection';
import { PostCommit } from '#shared/post-commit';
import { markDead, retryDead } from './dead.ts';
import { complete, fail, release, reschedule } from './results.ts';

const NOW = new Date('2026-01-01T12:00:00.000Z');
let tdb: TestDatabase;

beforeAll(async () => {
  tdb = await startTestDatabase();
});
afterAll(async () => {
  await (tdb as TestDatabase | undefined)?.stop();
});
beforeEach(async () => {
  await tdb.reset();
});

async function seed(
  opts: { kind?: 'process_inbox' | 'send_prompt'; status?: 'running' | 'dead' } = {},
) {
  const id = randomUUID();
  const leaseToken = randomUUID();
  const running = (opts.status ?? 'running') === 'running';
  await tdb.sql
    .insertInto('jobs')
    .values({
      id,
      kind: opts.kind ?? 'process_inbox',
      payload: { envelope: {}, body: {} },
      payload_v: 1,
      account_id: opts.kind === 'send_prompt' ? 'acct-a' : null,
      priority: 1,
      run_at: NOW,
      attempts: 1,
      max_attempts: 3,
      status: opts.status ?? 'running',
      lease_token: running ? leaseToken : null,
      lease_until: running ? NOW : null,
      dedupe_key: null,
      created_at: NOW,
      finished_at: running ? null : NOW,
      first_released_at: null,
      last_error: null,
      attempt_started: true,
    })
    .execute();
  return { id, leaseToken };
}

async function row(id: string) {
  return tdb.sql
    .selectFrom('jobs')
    .select(['attempt_started', 'attempts', 'status'])
    .where('id', '=', id)
    .executeTakeFirstOrThrow();
}

describe('attempt marker on job transitions', () => {
  it('clears the marker on successful completion', async () => {
    const lease = await seed();
    expect(await withTx(tdb.db, (tx) => complete(tx, lease, NOW))).toBe('ok');
    expect(await row(lease.id)).toEqual({ attempt_started: false, attempts: 1, status: 'done' });
  });

  it('clears the marker when a failed job is requeued', async () => {
    const lease = await seed();
    const post = new PostCommit();
    expect(
      await withTx(tdb.db, (tx) =>
        fail(tx, lease, { message: 'failure' }, { hooks: testDeadHooks, now: NOW, post }),
      ),
    ).toEqual({ result: 'ok' });
    expect(await row(lease.id)).toEqual({ attempt_started: false, attempts: 1, status: 'queued' });
  });

  it('clears the marker and refunds a rescheduled attempt', async () => {
    const lease = await seed();
    expect(await withTx(tdb.db, (tx) => reschedule(tx, lease, NOW))).toBe('ok');
    expect(await row(lease.id)).toEqual({ attempt_started: false, attempts: 0, status: 'queued' });
  });

  it('clears the marker and refunds a released attempt', async () => {
    const lease = await seed();
    const post = new PostCommit();
    expect(
      await withTx(tdb.db, (tx) => release(tx, lease, { hooks: testDeadHooks, now: NOW, post })),
    ).toEqual({
      result: 'ok',
    });
    expect(await row(lease.id)).toEqual({ attempt_started: false, attempts: 0, status: 'queued' });
  });

  it('clears the marker on dead and operator retry transitions', async () => {
    const lease = await seed();
    const result = await withTx(tdb.db, (tx) =>
      markDead(tx, lease, {
        hooks: testDeadHooks,
        post: new PostCommit(),
        reason: 'max_attempts',
        lastError: 'failure',
        now: NOW,
      }),
    );
    expect(result.result).toBe('ok');
    expect(await row(lease.id)).toEqual({ attempt_started: false, attempts: 1, status: 'dead' });
    await tdb.sql
      .updateTable('jobs')
      .set({ attempt_started: true })
      .where('id', '=', lease.id)
      .execute();
    expect(
      await withTx(tdb.db, (tx) => retryDead(tx, { id: lease.id, accountId: null, now: NOW })),
    ).toBe('retried');
    expect(await row(lease.id)).toEqual({ attempt_started: false, attempts: 0, status: 'queued' });
  });

  it('retains the marker when dead-letter settlement fails', async () => {
    const lease = await seed({ kind: 'send_prompt' });
    await withTx(tdb.db, async (tx) => {
      await expect(
        markDead(tx, lease, {
          hooks: testDeadHooks,
          post: new PostCommit(),
          reason: 'max_attempts',
          lastError: 'failure',
          now: NOW,
        }),
      ).rejects.toThrow('no onDead hook');
    });
    expect(await row(lease.id)).toEqual({ attempt_started: true, attempts: 1, status: 'running' });
  });

  it('retains the marker when a stale holder tries to settle', async () => {
    const lease = await seed();
    expect(
      await withTx(tdb.db, (tx) => complete(tx, { ...lease, leaseToken: randomUUID() }, NOW)),
    ).toBe('lease_lost');
    expect(await row(lease.id)).toEqual({ attempt_started: true, attempts: 1, status: 'running' });
  });
});
