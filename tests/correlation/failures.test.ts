import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { pauseAccountUntil } from '#db/accounts';
import { withTx } from '#db/connection';
import { deleteOldInboxEvents, redactUnmatched } from '#db/retention';
import { countUnsentPromptsOlderThan } from '#db/waits';
import { inboxKey } from '#jobs/kinds';
import { beforeWrite, success, unknown4xx } from '#platform/fake/scenarios';
import { batchWebhook } from '../support/webhooks.ts';
import { createCorrelationHarness } from './harness.ts';
import { startTestDatabase, type TestDatabase } from '../support/postgres.ts';

let database: TestDatabase;
beforeAll(async () => {
  database = await startTestDatabase();
});
afterAll(async () => {
  await database?.stop();
});
beforeEach(async () => {
  await database.reset();
});

describe('prompt failures', () => {
  it('a `permanent` prompt failure closes the wait, and a later DM from that user is `unmatched`', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.comment('comment');
    h.fake.script('sendPrivateReply', unknown4xx());
    await h.driver.drain();
    const wait = await database.sql.selectFrom('waits').selectAll().executeTakeFirstOrThrow();
    expect(wait.status).toBe('expired');
    expect(wait.end_reason).toBe('send_failed');
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', wait.run_id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
    await h.dm('late', 'person', 'test@example.com');
    await h.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'late')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('unmatched');
  });
  it('backlog delays the prompt: timeout counts from send, not from `opened_at`; `prompt_send_lag` fires on an unsent prompt older than 1 h', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.comment('comment');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    const opened = await database.sql.selectFrom('waits').selectAll().executeTakeFirstOrThrow();
    await withTx(database.db, (tx) =>
      pauseAccountUntil(tx, {
        accountId: 'account',
        until: new Date(h.clock.now().getTime() + 3_601_000),
        reason: 'test',
      }),
    );
    h.clock.advance(3_600_001);
    await h.driver.drain();
    expect(
      await withTx(database.db, (tx) =>
        countUnsentPromptsOlderThan(tx, new Date(h.clock.now().getTime() - 3_600_000)),
      ),
    ).toBe(1);
    expect(
      (await database.sql.selectFrom('waits').select('prompt_sent_at').executeTakeFirstOrThrow())
        .prompt_sent_at,
    ).toBeNull();
    h.clock.advance(999);
    await h.driver.drain();
    const sent = await database.sql.selectFrom('waits').selectAll().executeTakeFirstOrThrow();
    expect(sent.prompt_sent_at?.getTime()).toBe(h.clock.now().getTime());
    expect(sent.timeout_at?.getTime()).toBe(h.clock.now().getTime() + 24 * 60 * 60 * 1000);
    expect(sent.opened_at?.getTime()).toBe(opened.opened_at?.getTime());
  });

  it('an `unmatched` row survives the 30-day sweep, is redacted at 90 days, and a row re-routed to `answered` follows the 30-day rule (retention suite, ADR-0001)', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.dm('unmatched', 'stranger', 'private@example.com');
    await h.driver.runKind('process_inbox');
    await h.comment('comment', 'provisional');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    await h.dm('rerouted', 'bound', 'answer@example.com');
    await h.driver.runKind('process_inbox');
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    await h.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'rerouted')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('answered');
    const day = 24 * 60 * 60 * 1000;
    h.clock.advance(30 * day + 1);
    await withTx(database.db, (tx) =>
      redactUnmatched(tx, {
        before: new Date(h.clock.now().getTime() - 90 * day),
        limit: 1000,
        now: h.clock.now(),
      }),
    );
    const afterEarlyRedaction = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .where('external_id', '=', 'unmatched')
      .executeTakeFirstOrThrow();
    expect(afterEarlyRedaction.redacted_at).toBeNull();
    expect(JSON.stringify(afterEarlyRedaction.payload)).toContain('private@example.com');
    await withTx(database.db, (tx) =>
      deleteOldInboxEvents(tx, {
        before: new Date(h.clock.now().getTime() - 30 * day),
        limit: 1000,
      }),
    );
    expect(
      await database.sql
        .selectFrom('inbox_events')
        .selectAll()
        .where('external_id', '=', 'rerouted')
        .execute(),
    ).toHaveLength(0);
    expect(
      await database.sql
        .selectFrom('inbox_events')
        .selectAll()
        .where('external_id', '=', 'unmatched')
        .execute(),
    ).toHaveLength(1);
    const survivor = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .where('external_id', '=', 'unmatched')
      .executeTakeFirstOrThrow();
    expect(survivor.routing_outcome).toBe('unmatched');
    expect(JSON.stringify(survivor.payload)).toContain('private@example.com');
    expect(survivor.redacted_at).toBeNull();
    h.clock.advance(60 * day);
    await withTx(database.db, (tx) =>
      deleteOldInboxEvents(tx, {
        before: new Date(h.clock.now().getTime() - 30 * day),
        limit: 1000,
      }),
    );
    const afterLateDeletion = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .where('external_id', '=', 'unmatched')
      .executeTakeFirstOrThrow();
    expect(afterLateDeletion.routing_outcome).toBe('unmatched');
    expect(afterLateDeletion.redacted_at).toBeNull();
    expect(JSON.stringify(afterLateDeletion.payload)).toContain('private@example.com');
    await withTx(database.db, (tx) =>
      redactUnmatched(tx, {
        before: new Date(h.clock.now().getTime() - 90 * day),
        limit: 1000,
        now: h.clock.now(),
      }),
    );
    const kept = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .where('external_id', '=', 'unmatched')
      .executeTakeFirstOrThrow();
    expect(kept.payload).toEqual({ text: '[redacted]' });
    expect(kept.redacted_at).not.toBeNull();
  });

  it('a `prompt` job going `dead` closes the wait `send_failed`, fails the run and promotes the next queued wait', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.seed('post-scoped.json');
    await h.comment('first');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    await h.comment('second', 'person', '17900000000000001');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    const first = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    const queued = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'queued')
      .executeTakeFirstOrThrow();
    const prompt = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', `prompt:${first.id}`)
      .executeTakeFirstOrThrow();
    await database.sql
      .updateTable('jobs')
      .set({ attempts: prompt.max_attempts - 1 })
      .where('id', '=', prompt.id)
      .execute();
    h.fake.script('sendPrivateReply', beforeWrite('refused'));
    await h.driver.runKind('send_prompt');
    expect(
      (
        await database.sql
          .selectFrom('jobs')
          .select('status')
          .where('id', '=', prompt.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('dead');
    expect(
      await database.sql
        .selectFrom('waits')
        .select(['status', 'end_reason'])
        .where('id', '=', first.id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'expired', end_reason: 'send_failed' });
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason'])
        .where('id', '=', first.run_id)
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'failed', end_reason: 'send_failed' });
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', queued.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('open');
    expect(
      await database.sql.selectFrom('waits').selectAll().where('status', '=', 'open').execute(),
    ).toHaveLength(1);
  });

  it('private-reply wait promoted after 7 days becomes `expired`; queue overflow records `queue_full`', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    for (let i = 0; i < 5; i++) {
      await h.comment(`comment${i}`, 'person', `post${i}`);
      await h.driver.drain();
    }
    expect(
      await database.sql.selectFrom('waits').selectAll().where('status', '=', 'queued').execute(),
    ).toHaveLength(3);
    expect(
      await database.sql
        .selectFrom('waits')
        .selectAll()
        .where('end_reason', '=', 'queue_full')
        .execute(),
    ).toHaveLength(1);
    const queued = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'queued')
      .execute();
    h.clock.advance(7 * 24 * 60 * 60 * 1000 + 1);
    await h.driver.drain();
    const expired = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where(
        'id',
        'in',
        queued.map((w) => w.id),
      )
      .execute();
    expect(expired.map((w) => [w.status, w.end_reason])).toEqual(
      queued.map(() => ['expired', 'window_guard']),
    );
    const runs = await database.sql
      .selectFrom('runs')
      .selectAll()
      .where(
        'id',
        'in',
        queued.map((w) => w.run_id),
      )
      .execute();
    expect(runs.map((r) => [r.status, r.end_reason])).toEqual(
      queued.map(() => ['ended', 'window_guard']),
    );
    expect(
      await database.sql.selectFrom('waits').selectAll().where('status', '=', 'queued').execute(),
    ).toHaveLength(0);
    expect(
      await database.sql
        .selectFrom('waits')
        .selectAll()
        .where('end_reason', '=', 'window_guard')
        .execute(),
    ).toHaveLength(3);
  });

  it('duplicate DM webhook (same `mid`) resumes the run once; an edit event changes nothing', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.comment('comment');
    await h.driver.drain();
    const wait = await database.sql.selectFrom('waits').selectAll().executeTakeFirstOrThrow();
    expect(wait.status).toBe('open');
    expect(await h.dm('mid', 'person', 'test@example.com')).toBe(1);
    expect(await h.dm('mid', 'person', 'test@example.com')).toBe(0);
    await h.driver.drain();
    const inboxBeforeEdit = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .orderBy('id')
      .execute();
    const jobsBeforeEdit = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .orderBy('id')
      .execute();
    const callsBeforeEdit = structuredClone(h.fake.calls);
    const contactsBeforeEdit = await database.sql
      .selectFrom('contacts')
      .selectAll()
      .orderBy('id')
      .execute();
    const waitBeforeEdit = await database.sql.selectFrom('waits').selectAll().execute();
    const runsBeforeEdit = await database.sql.selectFrom('runs').selectAll().execute();
    const executionsBeforeEdit = await database.sql
      .selectFrom('step_executions')
      .selectAll()
      .orderBy('id')
      .execute();
    const unmatchedBeforeEdit = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .where('routing_outcome', '=', 'unmatched')
      .execute();
    await h.post(
      batchWebhook([
        {
          id: 'account',
          time: Math.floor(h.clock.now().getTime() / 1000),
          messaging: [
            {
              sender: { id: 'person' },
              recipient: { id: 'account' },
              timestamp: h.clock.now().getTime(),
              message_edit: { mid: 'mid', text: 'changed@example.com', num_edit: 1 },
            },
          ],
        },
      ]),
    );
    await h.driver.drain();
    const inboxAfterEdit = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .orderBy('id')
      .execute();
    const existingInboxIds = new Set(inboxBeforeEdit.map((row) => row.id));
    expect(inboxAfterEdit.filter((row) => existingInboxIds.has(row.id))).toEqual(inboxBeforeEdit);
    const addedInbox = inboxAfterEdit.filter((row) => !existingInboxIds.has(row.id));
    expect(addedInbox).toHaveLength(1);
    expect(addedInbox[0]?.event_kind).toBe('message_edit');
    expect(addedInbox[0]?.routing_outcome).toBeNull();
    const jobsAfterEdit = await database.sql.selectFrom('jobs').selectAll().orderBy('id').execute();
    const existingJobIds = new Set(jobsBeforeEdit.map((row) => row.id));
    expect(jobsAfterEdit.filter((row) => existingJobIds.has(row.id))).toEqual(jobsBeforeEdit);
    const addedJobs = jobsAfterEdit.filter((row) => !existingJobIds.has(row.id));
    expect(addedJobs).toHaveLength(1);
    expect(addedJobs[0]?.kind).toBe('process_inbox');
    expect(addedJobs[0]?.status).toBe('done');
    expect(addedJobs[0]?.dedupe_key).toBe(inboxKey(addedInbox[0]!.id));
    expect(h.fake.calls).toEqual(callsBeforeEdit);
    expect(await database.sql.selectFrom('contacts').selectAll().orderBy('id').execute()).toEqual(
      contactsBeforeEdit,
    );
    expect(await database.sql.selectFrom('waits').selectAll().execute()).toEqual(waitBeforeEdit);
    expect(await database.sql.selectFrom('runs').selectAll().execute()).toEqual(runsBeforeEdit);
    expect(
      await database.sql.selectFrom('step_executions').selectAll().orderBy('id').execute(),
    ).toEqual(executionsBeforeEdit);
    expect(
      await database.sql
        .selectFrom('inbox_events')
        .selectAll()
        .where('routing_outcome', '=', 'unmatched')
        .execute(),
    ).toEqual(unmatchedBeforeEdit);
    const rows = await database.sql
      .selectFrom('inbox_events')
      .selectAll()
      .where('external_id', '=', 'mid')
      .execute();
    expect(rows).toHaveLength(1);
    expect(rows[0]?.routing_outcome).toBe('answered');
    const completed = await database.sql.selectFrom('runs').selectAll().executeTakeFirstOrThrow();
    expect(completed.status).toBe('ended');
    expect(completed.context).toEqual({ email: 'test@example.com' });
    expect(h.fake.calls.filter((c) => c.method === 'sendMessage')).toHaveLength(1);
  });
});
