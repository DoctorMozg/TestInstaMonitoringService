import { randomUUID } from 'node:crypto';
import { insertAlias } from '#db/contacts';
import { withTx } from '#db/connection';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { metrics } from '#shared/metrics';
import { success } from '#platform/fake/scenarios';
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

describe('identity correlation', () => {
  it('`recipient_id != from.id`: wait rebinds, alias written, an earlier `unmatched` DM is re-routed', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.comment('comment', 'provisional');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    await h.dm('early', 'bound', 'test@example.com');
    await h.driver.runKind('process_inbox');
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'early')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('unmatched');
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    await h.driver.runKind('send_prompt');
    const wait = await database.sql.selectFrom('waits').selectAll().executeTakeFirstOrThrow();
    expect(wait.contact_igsid).toBe('bound');
    expect(
      await database.sql.selectFrom('contact_aliases').selectAll().executeTakeFirstOrThrow(),
    ).toMatchObject({ comment_author_id: 'provisional', igsid: 'bound' });
    await h.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'early')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('answered');
    expect(
      (await database.sql.selectFrom('waits').selectAll().executeTakeFirstOrThrow()).status,
    ).toBe('satisfied');
  });
  it('IDs differ, second comment from the same user after the rebind: resolves via alias, is queued, no second open wait, no unique-index violation in the result transaction', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    await h.comment('first', 'provisional', 'post1');
    await h.driver.drain();
    await h.comment('second', 'provisional', 'post2');
    await h.driver.drain();
    const waits = await database.sql.selectFrom('waits').selectAll().execute();
    expect(waits.map((w) => w.status).sort()).toEqual(['open', 'queued']);
    expect(waits.map((w) => w.contact_igsid)).toEqual(['bound', 'bound']);
    const secondRun = await database.sql
      .selectFrom('runs')
      .selectAll()
      .where('trigger_comment_id', '=', 'second')
      .executeTakeFirstOrThrow();
    const secondWait = waits.find((w) => w.run_id === secondRun.id);
    expect(secondWait?.status).toBe('queued');
    expect(await database.sql.selectFrom('contact_aliases').selectAll().execute()).toHaveLength(1);
    await h.dm('first-answer', 'bound', 'first@example.com');
    await h.driver.drain();
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    h.clock.advance(30_000);
    await h.driver.drain();
    const sent = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('id', '=', secondWait!.id)
      .executeTakeFirstOrThrow();
    expect(sent.status).toBe('open');
    expect(sent.contact_igsid).toBe('bound');
    expect(sent.prompt_sent_at).not.toBeNull();
    const prompt = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', `prompt:${sent.id}`)
      .executeTakeFirstOrThrow();
    expect(prompt.status).toBe('done');
    expect(
      await database.sql
        .selectFrom('jobs')
        .selectAll()
        .where('dedupe_key', '=', `timeout:${sent.id}`)
        .execute(),
    ).toHaveLength(1);
    expect(
      await database.sql
        .selectFrom('step_executions')
        .select('status')
        .where('run_id', '=', secondRun.id)
        .where('channel', '=', 'private_reply')
        .executeTakeFirstOrThrow(),
    ).toEqual({ status: 'succeeded' });
  });

  it('rebind target key already holds an `open` wait: no alias, no re-key; `prompt_sent_at` set, `wait_timeout` enqueued, the wait times out on its old key, alert fires', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.comment('first', 'bound', 'post1');
    await h.driver.drain();
    const before =
      (await metrics.waitUnboundTotal.get()).values.find(
        (v) => v.labels.cause === 'rebind_conflict',
      )?.value ?? 0;
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    await h.comment('second', 'provisional', 'post2');
    await h.driver.drain();
    const provisional = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('contact_igsid', '=', 'provisional')
      .executeTakeFirstOrThrow();
    expect(provisional.status).toBe('open');
    expect(provisional.prompt_sent_at).not.toBeNull();
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('contact_igsid', '=', 'bound')
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('open');
    const timeout = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('dedupe_key', '=', `timeout:${provisional.id}`)
      .executeTakeFirstOrThrow();
    expect(timeout.kind).toBe('wait_timeout');
    expect(timeout.run_at.getTime()).toBe(
      provisional.prompt_sent_at!.getTime() + 24 * 60 * 60 * 1000,
    );
    expect(
      await database.sql
        .selectFrom('contact_aliases')
        .selectAll()
        .where('comment_author_id', '=', 'provisional')
        .execute(),
    ).toHaveLength(0);
    expect(
      await database.sql
        .selectFrom('jobs')
        .selectAll()
        .where('dedupe_key', '=', `timeout:${provisional.id}`)
        .execute(),
    ).toHaveLength(1);
    expect(
      (await metrics.waitUnboundTotal.get()).values.find(
        (v) => v.labels.cause === 'rebind_conflict',
      )?.value,
    ).toBe(before + 1);
    h.clock.advance(24 * 60 * 60 * 1000);
    await h.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('waits')
          .select('status')
          .where('id', '=', provisional.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('timed_out');
  });

  it('alias insert hits a stored different `igsid`: stored one kept, `wait_unbound` counted, no error raised in the result transaction', async () => {
    const h = createCorrelationHarness(database);
    await h.seed();
    await h.comment('comment', 'provisional');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    await withTx(database.db, (tx) =>
      insertAlias(tx, {
        id: randomUUID(),
        platform: 'instagram',
        accountId: 'account',
        commentAuthorId: 'provisional',
        igsid: 'stored',
      }),
    );
    const before =
      (await metrics.waitUnboundTotal.get()).values.find(
        (v) => v.labels.cause === 'rebind_conflict',
      )?.value ?? 0;
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    await h.driver.drain();
    expect(
      (await database.sql.selectFrom('contact_aliases').selectAll().executeTakeFirstOrThrow())
        .igsid,
    ).toBe('stored');
    expect(
      (await metrics.waitUnboundTotal.get()).values.find(
        (v) => v.labels.cause === 'rebind_conflict',
      )?.value,
    ).toBe(before + 1);
    expect(
      (await database.sql.selectFrom('waits').select('prompt_sent_at').executeTakeFirstOrThrow())
        .prompt_sent_at,
    ).not.toBeNull();
  });

  it('IDs differ and a second comment arrives before the first send returns: its wait is `queued` on the provisional key, is re-keyed by the rebind, counts toward the queue cap, and is promoted when the first wait closes', async () => {
    let started: () => void = () => {};
    let release: () => void = () => {};
    const startedPromise = new Promise<void>((resolve) => {
      started = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const h = createCorrelationHarness(database, (gateway) => ({
      ...gateway,
      sendPrivateReply: async (input, signal) => {
        const result = await gateway.sendPrivateReply(input, signal);
        started();
        await gate;
        return result;
      },
    }));
    await h.seed();
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    await h.comment('first', 'provisional', 'post1');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    let queuedIds: string[] = [];
    const sending = h.driver.runKind('send_prompt');
    try {
      await startedPromise;
      for (let i = 2; i <= 5; i++) {
        h.clock.advance(1);
        await h.comment(`comment${i}`, 'provisional', `post${i}`);
        await h.driver.runKind('process_inbox');
        await h.driver.runKind('execute_step');
      }
      const provisional = await database.sql
        .selectFrom('waits')
        .selectAll()
        .where('contact_igsid', '=', 'provisional')
        .execute();
      expect(provisional.filter((w) => w.status === 'queued')).toHaveLength(3);
      queuedIds = provisional
        .filter((w) => w.status === 'queued')
        .map((w) => w.id)
        .sort();
      expect(provisional.filter((w) => w.end_reason === 'queue_full')).toHaveLength(1);
    } finally {
      release();
    }
    await sending;
    const secondRun = await database.sql
      .selectFrom('runs')
      .selectAll()
      .where('trigger_comment_id', '=', 'comment2')
      .executeTakeFirstOrThrow();
    const secondWait = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('run_id', '=', secondRun.id)
      .executeTakeFirstOrThrow();
    expect(secondWait.status).toBe('queued');
    expect(secondWait.contact_igsid).toBe('bound');
    expect(
      (
        await database.sql
          .selectFrom('runs')
          .select('contact_igsid')
          .where('id', '=', secondRun.id)
          .executeTakeFirstOrThrow()
      ).contact_igsid,
    ).toBe('bound');
    const rebound = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('contact_igsid', '=', 'bound')
      .execute();
    expect(
      rebound
        .filter((w) => w.status === 'queued')
        .map((w) => w.id)
        .sort(),
    ).toEqual(queuedIds);
    await h.comment('sixth', 'provisional', 'post6');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    const overflowRun = await database.sql
      .selectFrom('runs')
      .selectAll()
      .where('trigger_comment_id', '=', 'sixth')
      .executeTakeFirstOrThrow();
    const overflow = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('run_id', '=', overflowRun.id)
      .executeTakeFirstOrThrow();
    expect(overflow.status).toBe('expired');
    expect(overflow.end_reason).toBe('queue_full');
    await h.dm('answer', 'bound', 'first@example.com');
    await h.driver.drain();
    const promoted = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('contact_igsid', '=', 'bound')
      .where('status', '=', 'open')
      .executeTakeFirstOrThrow();
    expect(promoted.id).toBe(secondWait.id);
    expect(promoted.run_id).toBe(secondRun.id);
    expect(
      await database.sql
        .selectFrom('waits')
        .selectAll()
        .where('contact_igsid', '=', 'bound')
        .where('status', '=', 'queued')
        .execute(),
    ).toHaveLength(2);
  });

  it('a run created before the rebind, whose wait opens after it, sends its later `send_message` to the bound IGSID', async () => {
    let started: () => void = () => {};
    let release: () => void = () => {};
    const startedPromise = new Promise<void>((resolve) => {
      started = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let blocked = false;
    const h = createCorrelationHarness(database, (gateway) => ({
      ...gateway,
      sendPrivateReply: async (input, signal) => {
        const result = await gateway.sendPrivateReply(input, signal);
        if (!blocked) {
          blocked = true;
          started();
          await gate;
        }
        return result;
      },
    }));
    await h.seed();
    h.fake.script(
      'sendPrivateReply',
      success({ recipientId: 'bound' }),
      success({ recipientId: 'bound' }),
    );
    await h.comment('first', 'provisional', 'post1');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    let secondRunId = '';
    const sending = h.driver.runKind('send_prompt');
    try {
      await startedPromise;
      await h.comment('second', 'provisional', 'post2');
      await h.driver.runKind('process_inbox');
      expect(await database.sql.selectFrom('runs').selectAll().execute()).toHaveLength(2);
      secondRunId = (
        await database.sql
          .selectFrom('runs')
          .select('id')
          .where('trigger_comment_id', '=', 'second')
          .executeTakeFirstOrThrow()
      ).id;
      expect(await database.sql.selectFrom('waits').selectAll().execute()).toHaveLength(1);
    } finally {
      release();
    }
    await sending;
    await h.driver.drain();
    const secondWait = await database.sql
      .selectFrom('waits')
      .selectAll()
      .where('status', '=', 'queued')
      .executeTakeFirstOrThrow();
    expect(secondWait.run_id).toBe(secondRunId);
    expect(secondWait.contact_igsid).toBe('bound');
    await h.dm('first-answer', 'bound', 'first@example.com');
    await h.driver.drain();
    h.clock.advance(30_000);
    await h.driver.drain();
    await h.dm('second-answer', 'bound', 'second@example.com');
    await h.driver.drain();
    const sends = h.fake.calls.filter((c) => c.method === 'sendMessage');
    expect(sends).toHaveLength(2);
    expect(sends.every((c) => c.input.recipientIgsid === 'bound')).toBe(true);
    expect(
      sends.find((c) => c.input.text.includes('second@example.com'))?.input.recipientIgsid,
    ).toBe('bound');
    expect(
      (
        await database.sql
          .selectFrom('runs')
          .select('context')
          .where('id', '=', secondRunId)
          .executeTakeFirstOrThrow()
      ).context,
    ).toEqual({ email: 'second@example.com' });
  });

  it('a fast reply racing the rebind (barrier between the DM insert and the re-route scan) is matched, not stranded; a replay with one valid DM sends no retry prompt', async () => {
    let sendStarted: () => void = () => {};
    let releaseSend: () => void = () => {};
    const sendReady = new Promise<void>((resolve) => {
      sendStarted = resolve;
    });
    const gate = new Promise<void>((resolve) => {
      releaseSend = resolve;
    });
    const h = createCorrelationHarness(database, (gateway) => ({
      ...gateway,
      sendPrivateReply: async (input, signal) => {
        const result = await gateway.sendPrivateReply(input, signal);
        sendStarted();
        await gate;
        return result;
      },
    }));
    await h.seed();
    await h.comment('comment', 'provisional');
    await h.driver.runKind('process_inbox');
    await h.driver.runKind('execute_step');
    h.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    const sending = h.driver.runKind('send_prompt');
    await sendReady;
    await h.dm('race', 'bound', 'race@example.com');
    const holder = await database.pool.connect();
    let incoming: Promise<number> | undefined;
    try {
      await holder.query('BEGIN');
      const pid = (await holder.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]
        ?.pid;
      if (pid === undefined) throw new Error('missing lock holder pid');
      await holder.query("SELECT id FROM inbox_events WHERE external_id = 'race' FOR UPDATE");
      incoming = h.driver.runKind('process_inbox');
      let inboundPid: number | undefined;
      for (let i = 0; i < 200; i++) {
        const waiting = await database.pool.query<{ pid: number }>(
          'SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))',
          [pid],
        );
        inboundPid = waiting.rows[0]?.pid;
        if (inboundPid !== undefined) break;
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
      expect(inboundPid).toBeDefined();
      releaseSend();
      let rebinding = false;
      for (let i = 0; i < 200; i++) {
        const waiting = await database.pool.query<{ found: boolean }>(
          "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event = 'advisory' AND $1 = ANY(pg_blocking_pids(pid))) AS found",
          [inboundPid],
        );
        if (waiting.rows[0]?.found) {
          rebinding = true;
          break;
        }
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
      expect(rebinding).toBe(true);
      expect(
        (
          await holder.query<{ routing_outcome: string | null }>(
            "SELECT routing_outcome FROM inbox_events WHERE external_id = 'race'",
          )
        ).rows[0]?.routing_outcome,
      ).toBeNull();
      expect(await database.sql.selectFrom('contact_aliases').selectAll().execute()).toHaveLength(
        0,
      );
      await holder.query('COMMIT');
      await incoming;
      expect(
        (
          await database.sql
            .selectFrom('inbox_events')
            .select('routing_outcome')
            .where('external_id', '=', 'race')
            .executeTakeFirstOrThrow()
        ).routing_outcome,
      ).toBe('unmatched');
      await sending;
    } finally {
      releaseSend();
      await holder.query('ROLLBACK');
      holder.release();
      if (incoming !== undefined) await incoming;
    }
    const reroute = await database.sql
      .selectFrom('jobs')
      .selectAll()
      .where('kind', '=', 'reroute_unmatched')
      .executeTakeFirstOrThrow();
    expect(reroute.status).toBe('queued');
    expect(await h.driver.runKind('reroute_unmatched')).toBe(1);
    expect(
      (
        await database.sql
          .selectFrom('jobs')
          .select('status')
          .where('id', '=', reroute.id)
          .executeTakeFirstOrThrow()
      ).status,
    ).toBe('done');
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'race')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('answered');
    await database.reset();
    const replayCase = createCorrelationHarness(database);
    await replayCase.seed();
    await replayCase.comment('comment', 'provisional');
    await replayCase.driver.runKind('process_inbox');
    await replayCase.driver.runKind('execute_step');
    await replayCase.dm('bad', 'bound', 'not-an-email');
    replayCase.clock.advance(1);
    await replayCase.dm('good', 'bound', 'valid@example.com');
    await replayCase.driver.runKind('process_inbox');
    replayCase.fake.script('sendPrivateReply', success({ recipientId: 'bound' }));
    await replayCase.driver.runKind('send_prompt');
    await replayCase.driver.drain();
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'good')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('answered');
    expect(
      await database.sql
        .selectFrom('jobs')
        .selectAll()
        .where('kind', '=', 'send_retry_prompt')
        .execute(),
    ).toHaveLength(0);
    expect(
      await database.sql
        .selectFrom('runs')
        .select(['status', 'end_reason', 'context'])
        .executeTakeFirstOrThrow(),
    ).toEqual({
      status: 'ended',
      end_reason: 'completed',
      context: { email: 'valid@example.com' },
    });
    expect(
      replayCase.fake.calls.filter(
        (call) =>
          call.method === 'sendMessage' && call.input.text.includes("doesn't look like an email"),
      ),
    ).toHaveLength(0);
    expect(
      (
        await database.sql
          .selectFrom('inbox_events')
          .select('routing_outcome')
          .where('external_id', '=', 'bad')
          .executeTakeFirstOrThrow()
      ).routing_outcome,
    ).toBe('invalid');
  });
});
