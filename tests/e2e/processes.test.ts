import { describe, expect, it } from 'vitest';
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
    } as ProcessHandle;
    await expect(waitHealthy(handle, 1)).rejects.toThrow('spawn failed');
  });

  it('reports a failed child and keeps its diagnostics', async () => {
    const child = startProcess('missing-entry.ts', {});
    await expect(waitExit(child, 5000)).rejects.toThrow('missing-entry.ts');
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
