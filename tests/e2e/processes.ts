import { spawn, type ChildProcess } from 'node:child_process';
import { createServer } from 'node:net';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

export const APP_SECRET = 'test-meta-app-secret';
export const TOKEN_SECRET = 'test-gateway-token-secret';

export interface ProcessHandle {
  child: ChildProcess;
  output(): string;
  listeningPorts: ReadonlySet<number> | null;
  exited: Promise<{ code: number | null; signal: NodeJS.Signals | null; error?: Error }>;
}

export function startProcess(
  script: string,
  env: NodeJS.ProcessEnv,
  options: { observeListening?: boolean; preload?: string } = {},
): ProcessHandle {
  const observe = options.observeListening ?? true;
  const probe = fileURLToPath(new URL('./listen-probe.ts', import.meta.url));
  const imports = options.preload === undefined ? [] : ['--import', options.preload];
  const child = observe
    ? spawn(process.execPath, ['--import', probe, ...imports, script], {
        env,
        stdio: ['pipe', 'pipe', 'pipe', 'ipc'],
      })
    : spawn(process.execPath, [...imports, script], { env });
  const listeningPorts = observe ? new Set<number>() : null;
  child.on('message', (message: unknown) => {
    if (
      typeof message === 'object' &&
      message !== null &&
      'type' in message &&
      message.type === 'test-listening' &&
      'port' in message &&
      typeof message.port === 'number'
    )
      listeningPorts?.add(message.port);
  });
  let output = '';
  if (child.stdout === null || child.stderr === null) throw new Error('Missing child output pipes');
  child.stdout.on('data', (data: Buffer) => {
    output = (output + data.toString()).slice(-20000);
  });
  child.stderr.on('data', (data: Buffer) => {
    output = (output + data.toString()).slice(-20000);
  });
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null; error?: Error }>(
    (resolve) => {
      child.once('error', (error) => resolve({ code: null, signal: null, error }));
      child.once('exit', (code, signal) => resolve({ code, signal }));
    },
  );
  return { child, output: () => output, exited, listeningPorts };
}

export async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('freePort: no TCP address');
  await new Promise<void>((resolve, reject) =>
    server.close((err) => (err ? reject(err) : resolve())),
  );
  return address.port;
}

export function processEnv(url: string, apiPort: number, workerPort: number): NodeJS.ProcessEnv {
  return {
    DATABASE_URL: url,
    PLATFORM_ADAPTER: 'fake',
    META_APP_SECRET: APP_SECRET,
    META_VERIFY_TOKEN: 'test-verify-token',
    GATEWAY_TOKEN_SECRET: TOKEN_SECRET,
    API_PORT: String(apiPort),
    WORKER_HEALTH_PORT: String(workerPort),
  };
}

export async function waitUntil<T>(
  description: string,
  check: () => Promise<T | undefined>,
  timeoutMs: number,
): Promise<T> {
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    const result = await check();
    if (result !== undefined) return result;
    await delay(100);
  }
  throw new Error(`Timed out waiting for ${description}`);
}

export async function waitHealthy(handle: ProcessHandle, port: number): Promise<void> {
  const failed = handle.exited.then((result): never => {
    throw new Error(
      `Process exited before becoming healthy: ${result.error?.message ?? String(result.code)}: ${handle.output()}`,
    );
  });
  const deadline = performance.now() + 30000;
  while (performance.now() < deadline) {
    if (handle.listeningPorts !== null && !handle.listeningPorts.has(port)) {
      await Promise.race([failed, delay(100)]);
      continue;
    }
    const healthy = await Promise.race([
      failed,
      (async (): Promise<boolean> => {
        try {
          const response = await fetch(`http://127.0.0.1:${String(port)}/healthz`, {
            signal: AbortSignal.timeout(1000),
          });
          if (response.status !== 200) return false;
          const body: unknown = await response.json();
          return (
            typeof body === 'object' && body !== null && 'status' in body && body.status === 'ok'
          );
        } catch (err) {
          if (
            err instanceof TypeError ||
            err instanceof SyntaxError ||
            (err instanceof DOMException && err.name === 'TimeoutError')
          )
            return false;
          throw err;
        }
      })(),
    ]);
    if (healthy) {
      if (handle.child.connected) handle.child.disconnect();
      return;
    }
    await Promise.race([failed, delay(100)]);
  }
  throw new Error(`Health check timed out: ${handle.output()}`);
}

export async function waitExit(handle: ProcessHandle, timeoutMs: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  try {
    const result = await Promise.race([
      handle.exited,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error('Process exit timed out')), timeoutMs);
      }),
    ]);
    if (result.error !== undefined)
      throw new Error(`Process failed to spawn: ${result.error.message}: ${handle.output()}`);
    if (result.code !== 0 || result.signal !== null)
      throw new Error(
        `Process exited ${String(result.code)} / ${String(result.signal)}: ${handle.output()}`,
      );
  } finally {
    clearTimeout(timer);
  }
}

export async function stopProcess(handle: ProcessHandle): Promise<void> {
  if (handle.child.exitCode !== null || handle.child.signalCode !== null) {
    throw new Error(`Process exited before SIGTERM: ${handle.output()}`);
  }
  if (!handle.child.kill('SIGTERM')) throw new Error(`Could not send SIGTERM: ${handle.output()}`);
  try {
    await waitExit(handle, 35000);
  } catch (err) {
    const killed = handle.child.kill('SIGKILL');
    try {
      let timer: NodeJS.Timeout | undefined;
      try {
        await Promise.race([
          handle.exited,
          new Promise<never>((_resolve, reject) => {
            timer = setTimeout(() => reject(new Error('Process did not exit after SIGKILL')), 5000);
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
    } catch (killError) {
      throw new AggregateError(
        [err, killError],
        `Could not stop process (SIGKILL sent: ${String(killed)}): ${handle.output()}`,
      );
    }
    throw err;
  }
}

export async function cleanup(
  actions: readonly (() => Promise<void>)[],
  failure?: unknown,
): Promise<void> {
  const errors: unknown[] = [];
  for (const action of actions) {
    try {
      await action();
    } catch (err) {
      errors.push(err);
    }
  }
  if (errors.length > 0) {
    if (failure !== undefined) errors.unshift(failure);
    throw new AggregateError(errors, 'Cleanup failed');
  }
  if (failure !== undefined) throw failure;
}
