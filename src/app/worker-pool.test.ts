import { createServer, type Socket } from 'node:net';
import pg from 'pg';
import pino from 'pino';
import { describe, expect, it } from 'vitest';
import { startTestDatabase } from '../../tests/support/postgres.ts';
import { manageWorkerPool } from './worker-pool.ts';

const log = pino({ enabled: false });

describe('worker pool shutdown', () => {
  it('closes a stalled PostgreSQL handshake and rejects queued checkouts', async () => {
    const sockets = new Set<Socket>();
    const server = createServer((socket) => {
      sockets.add(socket);
      socket.on('close', () => sockets.delete(socket));
      socket.resume();
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') throw new Error('missing server address');
    const pool = new pg.Pool({ host: '127.0.0.1', port: address.port, max: 1 });
    const managed = manageWorkerPool(pool, log);
    try {
      const first = pool.connect().catch((err: unknown) => err);
      const second = pool.connect().catch((err: unknown) => err);
      await expect.poll(() => sockets.size).toBe(1);
      await managed.close();
      expect(await first).toBeInstanceOf(Error);
      expect(await second).toBeInstanceOf(Error);
      await expect(pool.connect()).rejects.toThrow('closing');
      await managed.close();
      await expect.poll(() => sockets.size).toBe(0);
      expect(pool.totalCount).toBe(0);
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve, reject) =>
        server.close((err) => (err ? reject(err) : resolve())),
      );
    }
  });

  it('rejects pending checkout and permits late release of a forced client', async () => {
    const database = await startTestDatabase();
    const pool = new pg.Pool({ connectionString: database.url, max: 1 });
    const managed = manageWorkerPool(pool, log);
    try {
      const client = await pool.connect();
      const pending = pool.connect().catch((err: unknown) => err);
      await managed.close();
      expect(await pending).toBeInstanceOf(Error);
      expect(() => client.release()).not.toThrow();
      expect(() => client.release()).not.toThrow();
      expect(pool.totalCount).toBe(0);
    } finally {
      await managed.close();
      await database.stop();
    }
  });

  it('preserves concurrency and cancels an idle checkout that arrives during shutdown', async () => {
    const database = await startTestDatabase();
    const pool = new pg.Pool({ connectionString: database.url, max: 2 });
    const managed = manageWorkerPool(pool, log);
    try {
      const first = await pool.connect();
      const second = await pool.connect();
      expect(pool.totalCount).toBe(2);
      const third = pool.connect();
      first.release();
      const promoted = await third;
      expect(pool.totalCount).toBe(2);
      promoted.release();
      second.release();
      const late = pool.connect().catch((err: unknown) => err);
      await managed.close();
      expect(await late).toBeInstanceOf(Error);
      expect(pool.totalCount).toBe(0);
      expect(pool.waitingCount).toBe(0);
    } finally {
      await managed.close();
      await database.stop();
    }
  });
});
