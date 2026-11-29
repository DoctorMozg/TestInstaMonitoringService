import { setImmediate as yieldTurn, setTimeout as sleep } from 'node:timers/promises';
import { describe, expect, it } from 'vitest';
import { currentLogFields, runWithLogContext, type LogFields } from './log-context.ts';

const ADR_0006_LOGGING =
  'ADR-0006 Tests and logging: "An AsyncLocalStorage context is set by the jobs runner for each claimed job and by the Fastify request hook for each request, so run, job and account ids appear on every line."';

describe(`${ADR_0006_LOGGING}: single flow`, () => {
  it('fields are empty outside any run', () => {
    expect(currentLogFields()).toEqual({});
  });

  it('fields set by a run are visible inside it and gone after it', () => {
    const inside = runWithLogContext({ run_id: 'run-1', account_id: 'acc-1' }, () =>
      currentLogFields(),
    );
    expect(inside).toEqual({ run_id: 'run-1', account_id: 'acc-1' });
    expect(currentLogFields()).toEqual({});
  });

  it("returns the callback's value, sync and promise", async () => {
    expect(runWithLogContext({}, () => 42)).toBe(42);
    await expect(runWithLogContext({ job_id: 'j' }, async () => 'done')).resolves.toBe('done');
  });

  it('nested runs merge, the inner value wins, and the outer fields come back after', () => {
    let inner: LogFields = {};
    let outerAfter: LogFields = {};
    runWithLogContext({ run_id: 'run-1', job_id: 'job-1' }, () => {
      inner = runWithLogContext({ job_id: 'job-2', job_kind: 'send_dm' }, () => currentLogFields());
      outerAfter = currentLogFields();
    });
    expect(inner).toEqual({ run_id: 'run-1', job_id: 'job-2', job_kind: 'send_dm' });
    expect(outerAfter).toEqual({ run_id: 'run-1', job_id: 'job-1' });
  });

  it('fields survive an await', async () => {
    const fields = await runWithLogContext({ request_id: 'req-1' }, async () => {
      await sleep(5);
      return currentLogFields();
    });
    expect(fields).toEqual({ request_id: 'req-1' });
  });

  it('returned fields are a copy that cannot change the context', () => {
    const second = runWithLogContext({ run_id: 'run-1' }, () => {
      const first = currentLogFields();
      first.run_id = 'mutated';
      return currentLogFields();
    });
    expect(second.run_id).toBe('run-1');
  });
});

describe(`${ADR_0006_LOGGING}: concurrent flows`, () => {
  it('context is isolated between interleaved async flows', async () => {
    // Gates force A to read, then B, then A again, so each read happens while the other flow is live.
    const gateA = Promise.withResolvers<void>();
    const gateB = Promise.withResolvers<void>();

    const flowA = runWithLogContext(
      { job_id: 'job-a', account_id: 'acc-a' },
      async (): Promise<LogFields[]> => {
        const first = currentLogFields();
        gateB.resolve();
        await gateA.promise;
        return [first, currentLogFields()];
      },
    );
    const flowB = runWithLogContext({ job_id: 'job-b' }, async (): Promise<LogFields[]> => {
      await gateB.promise;
      const first = currentLogFields();
      gateA.resolve();
      await yieldTurn();
      return [first, currentLogFields()];
    });

    const [readsA, readsB] = await Promise.all([flowA, flowB]);
    expect(readsA).toEqual([
      { job_id: 'job-a', account_id: 'acc-a' },
      { job_id: 'job-a', account_id: 'acc-a' },
    ]);
    expect(readsB).toEqual([{ job_id: 'job-b' }, { job_id: 'job-b' }]);
    expect(currentLogFields()).toEqual({});
  });

  it('flows finishing in reverse order each keep their own job id', async () => {
    const flows = Array.from({ length: 10 }, (_, i) =>
      runWithLogContext({ job_id: `job-${String(i)}` }, async () => {
        await sleep(10 - i);
        return currentLogFields().job_id;
      }),
    );
    expect(await Promise.all(flows)).toEqual(
      Array.from({ length: 10 }, (_, i) => `job-${String(i)}`),
    );
  });
});
