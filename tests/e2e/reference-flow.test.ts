import { readFile } from 'node:fs/promises';
import { PostgreSqlContainer } from '@testcontainers/postgresql';
import pg from 'pg';
import { expect, it } from 'vitest';
import { signToken } from '#management/auth';
import { commentWebhook, dmWebhook, sign, type MetaWebhook } from '../support/webhooks.ts';
import { PG_IMAGE } from '../support/pg-image.ts';
import {
  APP_SECRET,
  TOKEN_SECRET,
  cleanup,
  freePort,
  processEnv,
  startProcess,
  stopProcess,
  waitExit,
  waitHealthy,
  waitUntil,
  type ProcessHandle,
} from './processes.ts';

it('CI runs the reference flow with api and worker as two separate processes that talk only through Postgres', async () => {
  const container = await new PostgreSqlContainer(PG_IMAGE).start();
  const children: ProcessHandle[] = [];
  const client = new pg.Client({ connectionString: container.getConnectionUri() });
  let failure: unknown;
  try {
    const apiPort = await freePort();
    let workerPort = await freePort();
    while (workerPort === apiPort) workerPort = await freePort();
    const env = processEnv(container.getConnectionUri(), apiPort, workerPort);
    const migration = startProcess('src/app/migrate.ts', env);
    children.push(migration);
    await waitExit(migration, 30000);
    await client.connect();
    const api = startProcess('src/app/api.ts', env);
    children.push(api);
    const worker = startProcess('src/app/worker.ts', env);
    children.push(worker);
    await Promise.all([waitHealthy(api, apiPort), waitHealthy(worker, workerPort)]);
    const base = `http://127.0.0.1:${String(apiPort)}`;
    const accountId = 'e2e-account';
    const token = signToken({ accountId, expiresAt: new Date(Date.now() + 300_000) }, TOKEN_SECRET);
    const definition: unknown = JSON.parse(
      await readFile(
        new URL('../fixtures/definitions/reference-flow.json', import.meta.url),
        'utf8',
      ),
    );
    const created = await fetch(`${base}/v1/automations`, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify({ name: 'Pricing', definition }),
    });
    if (created.status !== 201)
      throw new Error(
        `Create automation failed: ${String(created.status)} ${await created.text()}`,
      );
    async function webhook(body: MetaWebhook): Promise<void> {
      const bytes = Buffer.from(JSON.stringify(body));
      const response = await fetch(`${base}/webhooks/instagram`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-hub-signature-256': sign(bytes, APP_SECRET),
        },
        body: bytes,
      });
      if (response.status !== 200)
        throw new Error(`Webhook failed: ${String(response.status)} ${await response.text()}`);
    }
    await webhook(
      commentWebhook({
        accountId,
        commentId: 'e2e-comment',
        postId: 'e2e-post',
        fromId: 'e2e-author',
        text: 'Pricing!',
        timeSec: Math.floor(Date.now() / 1000),
      }),
    );
    const run = await waitUntil(
      'prompt sent and rebound',
      async () => {
        const result = await client.query<{ id: string; contact_igsid: string }>(
          `SELECT r.id, r.contact_igsid FROM runs r JOIN waits w ON w.run_id = r.id WHERE r.account_id = $1 AND w.status = 'open' AND w.prompt_sent_at IS NOT NULL`,
          [accountId],
        );
        return result.rows[0];
      },
      60000,
    );
    expect(run.contact_igsid).toContain('fake-igsid-1');
    await webhook(
      dmWebhook({
        accountId,
        senderId: run.contact_igsid,
        mid: 'invalid-mid',
        text: 'not-an-email',
        timestampMs: Date.now(),
      }),
    );
    await waitUntil(
      'retry prompt',
      async () => {
        const result = await client.query<{ count: string }>(
          `SELECT count(*) FROM step_executions WHERE run_id = $1 AND step_id = 'ask' AND channel = 'dm' AND status = 'succeeded'`,
          [run.id],
        );
        return Number(result.rows[0]?.count) === 1 ? true : undefined;
      },
      60000,
    );
    await webhook(
      dmWebhook({
        accountId,
        senderId: run.contact_igsid,
        mid: 'valid-mid',
        text: 'person@example.com',
        timestampMs: Date.now(),
      }),
    );
    await waitUntil(
      'completed run and sends',
      async () => {
        const result = await client.query<{
          status: string;
          end_reason: string | null;
          email: string | null;
        }>(`SELECT status, end_reason, context->>'email' AS email FROM runs WHERE id = $1`, [
          run.id,
        ]);
        const sends = await client.query<{ step_id: string; channel: string }>(
          `SELECT step_id, channel FROM step_executions WHERE run_id = $1 AND status = 'succeeded'`,
          [run.id],
        );
        const row = result.rows[0];
        if (
          row?.status !== 'ended' ||
          row.end_reason !== 'completed' ||
          row.email !== 'person@example.com' ||
          sends.rows.length !== 4
        )
          return undefined;
        expect(sends.rows).toContainEqual({ step_id: 'ack', channel: 'public_reply' });
        expect(sends.rows).toContainEqual({ step_id: 'link', channel: 'dm' });
        expect(sends.rows.map((s) => s.step_id).sort()).toEqual(['ack', 'ask', 'ask', 'link']);
        expect(
          sends.rows
            .filter((s) => s.step_id === 'ask')
            .map((s) => s.channel)
            .sort(),
        ).toEqual(['dm', 'private_reply']);
        return true;
      },
      60000,
    );
    await cleanup([async () => stopProcess(api), async () => stopProcess(worker)]);
  } catch (err) {
    failure = err;
  } finally {
    await cleanup(
      [
        async () =>
          cleanup(
            children.map((child) => async () => {
              if (child.child.exitCode === null && child.child.signalCode === null)
                await stopProcess(child);
            }),
          ),
        async () => client.end(),
        async () => {
          await container.stop();
        },
      ],
      failure,
    );
  }
}, 300000);
