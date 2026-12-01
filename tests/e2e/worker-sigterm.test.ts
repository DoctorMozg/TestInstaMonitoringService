import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';
import { loadConfig } from '#app/config';
import { upsertAccountOnPublish } from '#db/accounts';
import { createAutomation } from '#db/automations';
import { withTx } from '#db/connection';
import { insertRun } from '#db/runs';
import { enqueue } from '#jobs/enqueue';
import { startTestDatabase } from '../support/postgres.ts';
import {
  freePort,
  processEnv,
  startProcess,
  stopProcess,
  waitHealthy,
  waitUntil,
} from './processes.ts';

it('a worker mid-send exits within 25 s on SIGTERM without an orphaned in-flight attempt', async () => {
  const db = await startTestDatabase();
  const now = new Date();
  const runId = randomUUID();
  const automationId = randomUUID();
  const versionId = randomUUID();
  const config = loadConfig({ DATABASE_URL: db.url, PLATFORM_ADAPTER: 'fake' }, 'worker');
  let worker: ReturnType<typeof startProcess> | undefined;
  try {
    await withTx(db.db, async (tx) => {
      await upsertAccountOnPublish(tx, {
        id: randomUUID(),
        accountId: 'account',
        now,
        buckets: config.buckets,
      });
      await createAutomation(tx, {
        id: automationId,
        versionId,
        accountId: 'account',
        name: 'test',
        now,
        definition: JSON.parse(
          readFileSync(
            new URL('../fixtures/definitions/reference-flow.json', import.meta.url),
            'utf8',
          ),
        ) as unknown,
      });
      await insertRun(tx, {
        id: runId,
        automationId,
        automationVersionId: versionId,
        platform: 'instagram',
        accountId: 'account',
        triggerCommentId: 'comment',
        triggerParentCommentId: null,
        postId: 'post',
        contactIgsid: 'person',
        triggerAuthorId: 'person',
        triggerCommentAt: now,
        triggerKey: 'trigger',
        onceKey: null,
        now,
      });
      await enqueue(tx, {
        kind: 'execute_step',
        body: { runId, cursorSeq: 0 },
        dedupeKey: `step:${runId}:0`,
        accountId: 'account',
        envelope: { runId, accountId: 'account' },
        runAt: now,
        now,
      });
    });
    const port = await freePort();
    const env = {
      ...processEnv(db.url, 1, port),
      POLL_MIN_MS: '10',
      POLL_MAX_MS: '20',
      ADAPTER_TIMEOUT_MS: '50000',
    };
    worker = startProcess('src/app/worker.ts', env, {
      preload: fileURLToPath(new URL('./fixtures/block-send.ts', import.meta.url)),
    });
    await waitHealthy(worker, port);
    await waitUntil(
      'blocked in-flight send',
      async () => {
        const row = await db.sql
          .selectFrom('step_executions')
          .select('status')
          .where('run_id', '=', runId)
          .where('status', '=', 'in_flight')
          .executeTakeFirst();
        return row === undefined || !worker?.output().includes('TEST_BLOCKED_SEND')
          ? undefined
          : true;
      },
      15000,
    );
    const start = performance.now();
    await stopProcess(worker);
    expect(performance.now() - start).toBeLessThan(25000);
    const attempts = await db.sql
      .selectFrom('step_executions')
      .select('status')
      .where('run_id', '=', runId)
      .execute();
    expect(attempts).toHaveLength(1);
    expect(attempts[0]?.status).toBe('unknown');
  } finally {
    try {
      if (
        worker !== undefined &&
        worker.child.exitCode === null &&
        worker.child.signalCode === null
      )
        await stopProcess(worker);
    } finally {
      await db.stop();
    }
  }
}, 60000);
