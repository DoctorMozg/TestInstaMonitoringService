import { Writable } from 'node:stream';
import pg from 'pg';
import pino from 'pino';
import { describe, expect, it } from 'vitest';
import { FakeClock } from '../../tests/support/fake-clock.ts';
import { startTestDatabase } from '../../tests/support/postgres.ts';
import { SEND_KINDS } from '#jobs/kinds';
import { loadConfig } from './config.ts';
import {
  assertSendHooks,
  buildWorker,
  createGateway,
  observeWorkerPool,
  WorkerShutdownTimeout,
} from './worker-app.ts';

const config = {
  ...loadConfig({ DATABASE_URL: 'postgres://localhost/test', PLATFORM_ADAPTER: 'fake' }, 'worker'),
  workerHealthPort: 0,
};
const clock = new FakeClock(new Date('2026-01-01T00:00:00Z'));
const log = pino({ enabled: false });

describe('worker composition', () => {
  it('requires every send hook and matching step registries', async () => {
    expect(() => assertSendHooks(SEND_KINDS)).not.toThrow();
    expect(() => assertSendHooks(SEND_KINDS.filter((kind) => kind !== 'send_prompt'))).toThrow(
      'send_prompt',
    );
    const pool = new pg.Pool({ connectionString: config.databaseUrl });
    await expect(
      buildWorker({
        config,
        pool,
        clock,
        log,
        gateway: createGateway(config, clock),
        executorKeys: ['wrong'],
      }),
    ).rejects.toThrow('wrong');
    await pool.end();
  });
  it('logs worker pool errors before startup and only once after worker construction', async () => {
    const pool = new pg.Pool({ connectionString: config.databaseUrl });
    const lines: string[] = [];
    const testLog = pino(
      {},
      new Writable({
        write(chunk: Buffer, _encoding, done) {
          lines.push(chunk.toString());
          done();
        },
      }),
    );
    observeWorkerPool(pool, testLog);
    pool.emit('error', new Error('before startup'));
    const worker = await buildWorker({
      config,
      pool,
      clock,
      log: testLog,
      gateway: createGateway(config, clock),
    });
    try {
      pool.emit('error', new Error('after startup'));
      const errors = lines.filter((line) => line.includes('idle pool error'));
      expect(errors).toHaveLength(2);
      expect(errors.every((line) => line.includes('"pool":"worker"'))).toBe(true);
      expect(lines.join('')).not.toContain('before startup');
      expect(lines.join('')).not.toContain('after startup');
    } finally {
      await worker.shutdown();
    }
  });
  it('serves health and metrics and closes resources on shutdown', async () => {
    const pool = new pg.Pool({ connectionString: config.databaseUrl });
    const lines: string[] = [];
    const testLog = pino(
      {},
      new Writable({
        write(chunk: Buffer, _encoding, done) {
          lines.push(chunk.toString());
          done();
        },
      }),
    );
    const worker = await buildWorker({
      config,
      pool,
      clock,
      log: testLog,
      gateway: createGateway(config, clock),
    });
    pool.emit('error', new Error('idle'));
    expect((await fetch(`http://127.0.0.1:${worker.healthPort}/healthz`)).status).toBe(200);
    expect(
      lines.some((line) => line.includes('idle pool error') && line.includes('"level":50')),
    ).toBe(true);
    const metrics = await (await fetch(`http://127.0.0.1:${worker.healthPort}/metrics`)).text();
    expect(metrics).toContain('jobs_dead_total{kind="subscription_check",reason="max_attempts"} 0');
    expect(metrics).toContain('send_unknown_delivered_total{channel="dm"} 0');
    expect((await fetch(`http://127.0.0.1:${worker.healthPort}/missing`)).status).toBe(404);
    await worker.shutdown();
    await worker.shutdown();
    await expect(fetch(`http://127.0.0.1:${worker.healthPort}/healthz`)).rejects.toThrow(
      'fetch failed',
    );
  });
  it('closes a worker pool with a query blocked on a database lock', async () => {
    const database = await startTestDatabase();
    const pool = new pg.Pool({ connectionString: database.url });
    const worker = await buildWorker({
      config,
      pool,
      clock,
      log,
      gateway: createGateway(config, clock),
    });
    const lock = await database.pool.connect();
    let client: pg.PoolClient | undefined;
    let shutdown: Promise<void> | undefined;
    try {
      await lock.query('SELECT pg_advisory_lock(921734)');
      client = await pool.connect();
      const pid = await client.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
      const blocked = client.query('SELECT pg_advisory_lock(921734)').then(
        () => 'completed',
        () => 'disconnected',
      );
      await expect
        .poll(
          async () => {
            const state = await database.pool.query<{ wait_event_type: string | null }>(
              'SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1',
              [pid.rows[0]?.pid],
            );
            return state.rows[0]?.wait_event_type;
          },
          { timeout: 5000 },
        )
        .toBe('Lock');
      shutdown = worker.shutdown();
      const outcome = await Promise.race([
        shutdown.then(() => 'closed'),
        new Promise<string>((resolve) => setTimeout(() => resolve('timeout'), 1000)),
      ]);
      expect(outcome).toBe('closed');
      expect(await blocked).toBe('disconnected');
    } finally {
      await lock.query('SELECT pg_advisory_unlock(921734)');
      lock.release();
      client?.release();
      await (shutdown ?? worker.shutdown());
      await database.stop();
    }
  });
  it('bounds shutdown when pool teardown stalls', async () => {
    const pool = new pg.Pool({ connectionString: config.databaseUrl });
    const end = pool.end.bind(pool);
    let releaseEnd: () => void = () => {};
    const gate = new Promise<void>((resolve) => {
      releaseEnd = resolve;
    });
    let endCalled = false;
    Object.defineProperty(pool, 'end', {
      configurable: true,
      value: () => {
        endCalled = true;
        return gate.then(() => end());
      },
    });
    const worker = await buildWorker({
      config: {
        ...config,
        runner: { ...config.runner, drainTimeoutMs: 100, drainAbortMarginMs: 20 },
      },
      pool,
      clock,
      log,
      gateway: createGateway(config, clock),
    });
    try {
      const result = await Promise.race([
        worker.shutdown().then(
          () => 'closed',
          (err: unknown) => (err instanceof WorkerShutdownTimeout ? 'deadline' : 'other error'),
        ),
        new Promise<string>((resolve) => setTimeout(() => resolve('hung'), 1000)),
      ]);
      expect(result).toBe('deadline');
      expect(endCalled).toBe(true);
      await expect(fetch(`http://127.0.0.1:${worker.healthPort}/healthz`)).rejects.toThrow(
        'fetch failed',
      );
    } finally {
      releaseEnd();
      await gate;
      delete (pool as { end?: typeof pool.end }).end;
    }
  });
  it('uses a prefixed fake gateway and refuses the unbuilt integration', async () => {
    const gateway = createGateway(config, clock);
    const result = await gateway.sendMessage(
      { accountId: 'a', recipientIgsid: 'b', text: 'c' },
      new AbortController().signal,
    );
    const other = await createGateway(config, clock).sendMessage(
      { accountId: 'a', recipientIgsid: 'b', text: 'c' },
      new AbortController().signal,
    );
    expect(result.messageId).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}-[0-9]+-fake-mid-1$/,
    );
    expect(other.messageId).not.toBe(result.messageId);
    let reads = 0;
    const instrumentedClock = {
      now: () => {
        reads++;
        return clock.now();
      },
    };
    await createGateway(config, instrumentedClock).sendMessage(
      { accountId: 'a', recipientIgsid: 'b', text: 'c' },
      new AbortController().signal,
    );
    expect(reads).toBeGreaterThan(0);
    expect(() => createGateway({ ...config, platformAdapter: 'instagram' }, clock)).toThrow(
      'ExistingIntegration',
    );
  });
});
