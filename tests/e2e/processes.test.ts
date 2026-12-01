import { createServer } from 'node:http';
import { describe, expect, it } from 'vitest';
import { HOLD_SCRIPT } from './fixtures/hold.ts';
import {
  cleanup,
  processEnv,
  startProcess,
  waitExit,
  waitHealthy,
  type ProcessHandle,
} from './processes.ts';

describe('process lifecycle', () => {
  it('reports a spawn failure while waiting for health', async () => {
    const handle = {
      exited: Promise.resolve({ code: null, signal: null, error: new Error('spawn failed') }),
      output: () => 'child output',
      listeningPorts: new Set<number>(),
    } as unknown as ProcessHandle;
    await expect(waitHealthy(handle, 1)).rejects.toThrow('spawn failed');
  });

  it('reports a failed child and keeps its diagnostics', async () => {
    const child = startProcess('missing-entry.ts', {});
    await expect(waitExit(child, 5000)).rejects.toThrow('missing-entry.ts');
  });

  it('starts a bare entry point without a preload or IPC channel', async () => {
    const child = startProcess(HOLD_SCRIPT, {}, { observeListening: false });
    expect(child.child.spawnargs).toEqual([process.execPath, HOLD_SCRIPT]);
    expect(child.child.connected).toBe(false);
    await waitExit(child, 5000);
  });

  it('does not mistake an unrelated healthy listener for the child', async () => {
    const server = createServer((_request, response) =>
      response.writeHead(200, { 'content-type': 'application/json' }).end('{"status":"ok"}'),
    );
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (address === null || typeof address === 'string') throw new Error('Missing address');
    try {
      const child = startProcess(HOLD_SCRIPT, {});
      await expect(waitHealthy(child, address.port)).rejects.toThrow(
        'Process exited before becoming healthy',
      );
    } finally {
      await new Promise<void>((resolve, reject) =>
        server.close((err) => (err ? reject(err) : resolve())),
      );
    }
  });

  it('continues cleanup after a failure and retains the original cause', async () => {
    const calls: string[] = [];
    const original = new Error('main failure');
    const cleanupError = new Error('client close failed');
    let result: unknown;
    try {
      await cleanup(
        [
          async () => {
            calls.push('client');
            throw cleanupError;
          },
          async () => {
            calls.push('container');
          },
        ],
        original,
      );
    } catch (err) {
      result = err;
    }
    expect(calls).toEqual(['client', 'container']);
    expect(result).toBeInstanceOf(AggregateError);
    expect((result as AggregateError).errors).toEqual([original, cleanupError]);
  });

  it('does not inherit unrelated application configuration', async () => {
    const previous = process.env['LOG_LEVEL'];
    process.env['LOG_LEVEL'] = 'not-a-level';
    try {
      const env = processEnv('postgres://local', 3001, 3002);
      expect(env['LOG_LEVEL']).toBeUndefined();
    } finally {
      if (previous === undefined) delete process.env['LOG_LEVEL'];
      else process.env['LOG_LEVEL'] = previous;
    }
  });
});
